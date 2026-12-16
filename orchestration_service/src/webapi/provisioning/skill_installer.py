# coding=utf-8
"""技能包物化流程（本地目录 / 沙箱）。

与端点资源分开：本模块不做平台 API 查询，只负责把已解析出的技能包下载、
解压并落到目标环境（本地目录或运行中的沙箱），因此不依赖 DTO 解析之外的网络接口。
"""

from __future__ import annotations

import asyncio
import shutil
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

from agno.utils.log import log_info, log_warning

from webapi.models.skills import SkillsResponse
from webapi.resources.skills import SkillsResource
from webapi.transport import WebPlatformTransport

if TYPE_CHECKING:
    # 仅类型标注需要：避免"只想下载技能到本地"的调用方被迫加载 opensandbox 依赖
    from opensandbox import Sandbox


class SkillInstaller:
    """技能包物化：下载、解压、落地（本地目录与沙箱两条路径）。

    Args:
        skills: 技能端点资源，用于按会话解析技能清单与下载地址。
        transport: HTTP 传输层，用于下载技能包直链。
    """

    def __init__(self, skills: SkillsResource, transport: WebPlatformTransport) -> None:
        self._skills = skills
        self._transport = transport

    async def install_to_directory(self, session_id: str, skills_dir) -> Path:
        """获取会话运行时 skills 并下载到本地目录。

        Args:
            session_id: 会话 ID。
            skills_dir: 本地技能根目录。

        Returns:
            Path: 落地后的技能根目录（原样返回 ``skills_dir``）。
        """
        skills_info = await self._skills.list_session_skills(session_id)
        log_info(f"获取到{session_id}的运行时 skills 信息: {skills_info}")
        return await self.persist_downloaded_skills(session_id, skills_info, skills_dir)

    async def install_into_sandbox(
        self,
        skills_info: list[SkillsResponse | dict],
        sandbox: Sandbox,
        target_path: str = "/workspace/.skills",
    ) -> None:
        """在指定的沙箱中下载skills并解压。 固定解压到 target_path 目录中

        Args:
            skills_info: 技能清单（支持 ``SkillsResponse`` 或等价 dict）。
            sandbox: 目标沙箱。
            target_path: 沙箱内技能根目录。
        """

        async def _download_one(skill_info: SkillsResponse | dict):
            if isinstance(skill_info, dict):
                try:
                    skill_info = SkillsResponse.model_validate(skill_info)
                except Exception:
                    return
            # url 放宽为可选后，残缺条目（如技能详情获取失败）可解析成功；
            # 空 url 会让沙箱内 curl 报 "no URL specified" 且本路径不查
            # exit_code，显式跳过避免静默空转。
            if not skill_info.url:
                log_warning(f"跳过无下载地址的 skill: {skill_info.skill_name}")
                return

            skill_name = skill_info.skill_name
            skill_dir = f"{target_path}/{skill_name}"
            # 合并 mkdir + curl + unzip + rm 为单条命令，减少沙箱 HTTP 往返次数
            await sandbox.commands.run(
                f'mkdir -p "{skill_dir}" && '
                f'curl -sSL -o "{skill_dir}/{skill_name}.zip" "{skill_info.url}" && '
                f'unzip -oq "{skill_dir}/{skill_name}.zip" -d "{skill_dir}" && '
                f'rm "{skill_dir}/{skill_name}.zip" && '
                f'chmod -R 777 "{skill_dir}"'
            )

        await asyncio.gather(*(_download_one(s) for s in skills_info))

    async def persist_downloaded_skills(
        self,
        session_id: str,
        skills_info: list[SkillsResponse | dict],
        skill_root_dir,
    ) -> Path:
        """把**已解析好的**技能清单落盘到本地目录，并返回 skills 根目录路径。

        与 :meth:`install_to_directory` 的区别：本方法不查询会话技能清单，直接使用
        调用方给的 ``skills_info``（调用方可能来自会话额外数据或 ``query_skills``），
        两者语义不可互换。

        Args:
            session_id: 会话 ID，仅用于临时目录前缀。
            skills_info: 技能清单（支持 ``SkillsResponse`` 或等价 dict）。
            skill_root_dir: 本地技能根目录。

        Returns:
            Path: 落地后的技能根目录（原样返回 ``skill_root_dir``）。
        """
        # 下载归档的中转文件写到系统临时目录，不落在源码目录 src/ 下
        temporary_root = Path("/tmp")
        await asyncio.to_thread(temporary_root.mkdir, parents=True, exist_ok=True)
        for skill_info in skills_info:
            if isinstance(skill_info, dict):
                try:
                    skill_info = SkillsResponse.model_validate(skill_info)
                except Exception:
                    continue
            skill_dir = skill_root_dir / skill_info.skill_name
            skill_dir.mkdir(parents=True, exist_ok=True)

            # 根据skills的MD5值，判断是否需要重新下载。
            # skills文件的md5值保存在skill_dir目录下的md5sum文件中，而下载地址的文件名就是skills的md5值
            md5sum_file = skill_dir / "md5sum"
            if md5sum_file.exists():
                with open(md5sum_file, "r") as f:
                    md5sum = f.read().strip()
            else:
                md5sum = None

            url_md5 = skill_info.url.split("/")[-1].split("?")[0]
            if md5sum == url_md5:
                continue

            with tempfile.TemporaryDirectory(
                prefix="skills_", dir=temporary_root,
            ) as tmp_dir:
                archive_path = Path(tmp_dir) / "runtime_skills.zip"
                archive_bytes = await self._transport.download(skill_info.url)
                await asyncio.to_thread(archive_path.write_bytes, archive_bytes)
                await asyncio.to_thread(
                    shutil.unpack_archive, str(archive_path), str(skill_dir),
                )
                md5sum_file.write_text(url_md5)

        return skill_root_dir
