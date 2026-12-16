# coding=utf-8

from inspect import iscoroutinefunction

from agno.skills.agent_skills import Skills
from agno.skills.errors import SkillValidationError
from agno.skills.loaders.base import SkillLoader
from agno.skills.skill import Skill
from agno.tools.function import Function
from agno.utils.log import log_debug, log_warning


# system prompt 中 skills 框架部分的固定说明，无论是否有 skills 都始终保持不变，
# 以保证 system prompt 稳定，避免 LLM provider 的 prompt caching 因 skills
# 有无或 skills 列表变化而失效。
_SKILLS_SYSTEM_PROMPT = """\
<skills_system>

## What are Skills?
Skills are packages of domain expertise that extend your capabilities. Each skill contains:
- **Instructions**: Detailed guidance on when and how to apply the skill
- **Scripts**: Executable code templates you can use or adapt
- **References**: Supporting documentation (guides, cheatsheets, examples)

## IMPORTANT: How to Use Skills
**Skill names are NOT callable functions.** You cannot call a skill directly by its name.
Instead, you MUST use the provided skill access tools:

1. `get_skill_instructions(skill_name)` - Load the full instructions for a skill
2. `get_skill_reference(skill_name, reference_path)` - Access specific documentation
3. `get_skill_script(skill_name, script_path, execute=False)` - Read or run scripts

## Progressive Discovery Workflow
1. **Browse**: Read runtime update messages to learn which skills are currently available
2. **Load**: When a task matches a skill, call `get_skill_instructions(skill_name)` first
3. **Reference**: Use `get_skill_reference` to access specific documentation as needed
4. **Scripts**: Use `get_skill_script` to read or execute scripts from a skill

**IMPORTANT**: References are documentation files (NOT executable). Only use `get_skill_script` \
when `<scripts>` lists actual script files. If `<scripts>none</scripts>`, do NOT call `get_skill_script`.
if `get_skill_instructions` return contains `"available_skills": ""`, it means there are no skills available.

## Dynamic Skills Loading
Skills can be dynamically loaded during the conversation.
When runtime skills become available or expand, you will be notified through runtime update messages.
Do NOT assume any specific skill is available unless a runtime update message explicitly announces it.
</skills_system>"""


class RuntimeSkills(Skills):
    """运行时技能管理器，在 agent 的 pre_hooks 中按需加载 skills。

    与 agno 框架原生 Skills 的核心区别：
    1. 构造时不加载 skills，推迟到每次 pre_hook 时按运行时上下文加载。
    2. skills 只增不减——新加载的 skill 追加到已有集合，不会清空已有 skill。
    3. get_system_prompt_snippet() 始终返回固定不变的 skills 框架说明，保证
       system prompt 稳定，LLM provider 的 prompt caching 不会因 skills
       列表变化而失效。
    4. get_tools() 始终返回 skill 访问工具，不受 skills 是否已加载影响，
       同样为了稳定 system prompt / tools 列表。
    5. 当前可用的 runtime skills 通过额外消息通知 LLM，而不是直接内联到
       system prompt 中。
    """

    def __init__(self, loaders: list[SkillLoader]):
        self.loaders = loaders
        self._skills: dict[str, Skill] = {}
        # 注意：故意跳过父类 __init__，父类会立即调用 _load_skills()；
        # 而我们需要推迟到 pre_hook 时按运行时上下文加载。
        # 已按 agno 3.1.2 的 ``Skills.__init__`` 核对：父类只设置 ``loaders`` /
        # ``_skills`` 两个属性，本类的等价初始化已覆盖；若升级 agno 后父类新增
        # 初始化状态，需要在这里补上兼容赋值。

    def _merge_skills(self, skills: list[Skill]) -> list[Skill]:
        """将 loader 返回的 skills 合并到当前集合，并返回本次新增的 skills。

        Args:
            skills: 某个 loader 返回的 Skill 列表。

        Returns:
            本次真正新增（按名称此前不存在）的 Skill 列表。
        """
        newly_added_skills: list[Skill] = []

        for skill in skills:
            is_new_skill = skill.name not in self._skills
            if not is_new_skill:
                log_warning(f"Duplicate skill name '{skill.name}', overwriting with newer version")
            else:
                newly_added_skills.append(skill)
            self._skills[skill.name] = skill

        return newly_added_skills

    def load(self, **kwargs) -> list[Skill]:
        """从所有 loader 同步加载 skills，并返回本次新增的 skills。"""
        newly_added_skills: list[Skill] = []

        for loader in self.loaders:
            try:
                skills = loader.load(**kwargs)
                newly_added_skills.extend(self._merge_skills(skills))
            except SkillValidationError:
                raise
            except Exception as exc:
                log_warning(f"Error loading skills from {loader}: {exc}")

        log_debug(f"Loaded {len(self._skills)} total skills")
        return newly_added_skills

    async def load_async(self, **kwargs) -> list[Skill]:
        """从所有 loader 异步加载 skills，并返回本次新增的 skills。

        每个 loader 自行决定是否有能力加载（例如 LocalDirSkillsLoader 在无 skill_path
        时返回空列表，WebSkillsLoader 在无 session_id 时返回空列表），因此广播给
        所有 loader 是安全的。
        """
        newly_added_skills: list[Skill] = []

        for loader in self.loaders:
            try:
                if iscoroutinefunction(loader.load):
                    skills = await loader.load(**kwargs)
                else:
                    skills = loader.load(**kwargs)
                newly_added_skills.extend(self._merge_skills(skills))
            except SkillValidationError:
                raise
            except Exception as exc:
                log_warning(f"Error loading skills from {loader}: {exc}")

        log_debug(f"Loaded {len(self._skills)} total skills")
        return newly_added_skills

    async def load_from_loader_async(self, loader_type: type, **kwargs) -> list[Skill]:
        """仅向指定类型的 loader 加载 skills，并返回本次新增的 skills。

        Args:
            loader_type: 要激活的 loader 的类型（精确匹配 isinstance）。
            **kwargs: 透传给 loader 的参数。

        Returns:
            本次真正新增（按名称此前不存在）的 Skill 列表。
        """
        newly_added_skills: list[Skill] = []

        for loader in self.loaders:
            if not isinstance(loader, loader_type):
                continue
            try:
                if iscoroutinefunction(loader.load):
                    skills = await loader.load(**kwargs)
                else:
                    skills = loader.load(**kwargs)
                newly_added_skills.extend(self._merge_skills(skills))
            except SkillValidationError:
                raise
            except Exception as exc:
                log_warning(f"Error loading skills from {loader}: {exc}")

        return newly_added_skills

    def get_system_prompt_snippet(self) -> str:
        """生成 system prompt 中的 skills 片段。

        这里故意不内联当前 skill 列表，只返回恒定不变的框架说明。
        当前可用的 runtime skills 会通过额外消息通知 LLM，而不是直接改写
        system prompt。这样可以保证 system prompt 的文本保持稳定，避免
        LLM provider 的 prompt caching 因 skill 列表变化而失效。
        """
        return _SKILLS_SYSTEM_PROMPT

    def get_runtime_update_message(self, announced_skill_names: list[str] | None = None) -> str:
        """生成 runtime skills 更新消息。

        该消息用于在不修改 system prompt 的前提下，向 LLM 通知当前可用的
        skills 以及本轮新加入的 skills。

        Args:
            announced_skill_names: 本轮需要重点标记为“新加入”的 skill 名称列表。

        Returns:
            供插入到额外消息中的文本。
        """
        lines = [
            "<runtime_skills_update>",
            "The available runtime skills for this conversation have been updated.",
        ]

        if announced_skill_names:
            lines.append(f"Newly added skills in this update: {', '.join(announced_skill_names)}")

        lines.append("")
        lines.append("<available_runtime_skills>")

        for skill in self._skills.values():
            lines.append("<skill>")
            lines.append(f"  <name>{skill.name}</name>")
            lines.append(f"  <description>{skill.description}</description>")
            if skill.scripts:
                script_names = [item["name"] if isinstance(item, dict) else item for item in skill.scripts]
                lines.append(f"  <scripts>{', '.join(script_names)}</scripts>")
            else:
                lines.append("  <scripts>none</scripts>")
            if skill.references:
                reference_names = [item["name"] if isinstance(item, dict) else item for item in skill.references]
                lines.append(f"  <references>{', '.join(reference_names)}</references>")
            else:
                lines.append("  <references>none</references>")
            lines.append("</skill>")

        lines.append("</available_runtime_skills>")
        lines.append("</runtime_skills_update>")
        return "\n".join(lines)

    def get_tools(self) -> list[Function]:
        """返回 skill 访问工具列表。

        始终返回工具（不受 skills 是否已加载影响），以保证 tools 列表稳定，
        避免 LLM provider 的 prompt caching 因工具列表变化而失效。
        """
        return super().get_tools()
