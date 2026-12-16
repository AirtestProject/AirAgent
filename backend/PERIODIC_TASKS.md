# 定时任务（Celery Beat）

开源版本使用 `django_celery_beat` 的 DatabaseScheduler，周期任务保存在数据库表里，不在 `settings.py` 中硬编码。下面 5 个是开源版**必须**的核心周期任务：

| 任务 | 调度间隔 | 作用 |
|---|---|---|
| `agent.tasks.scan_pending_result_notify` | 15 分钟 | 结果通知兜底：补发丢失的 activity 事件 |
| `agent.tasks.hitl_timeout_sweep` | 5 分钟 | HITL 超时兜底：倒计时丢失时自动恢复 |
| `agent.tasks.notify_timeout_sweep` | 1 分钟 | 自动化任务超时提醒 |
| `agent.tasks.dispatch_dw_offline_alert` | 2 分钟 | 数字员工离线告警兜底（Consul watch 也会实时触发） |
| `agent.tasks.refresh_stats_cache` | 30 分钟 | 统计看板缓存预热（可关，关了只是首屏变慢） |

## 自动注册（推荐）

启动 **beat** 时自动注册，无需额外操作：

```bash
celery -A aiplatform beat -l info
```

注册逻辑在 `aiplatform/celery.py` 的 `beat_init` 信号里，调用的是下面的管理命令。
数据库尚未迁移时只会打一条 warning，不会阻塞 beat 启动。

> 只有 beat 进程会注册；只启动 worker 不会注册。生产环境请确保 beat 与 worker 都在运行。

## 手动注册

```bash
python manage.py setup_core_periodic_tasks
```

命令是幂等的，重复执行不会重复创建任务。

### 覆盖已有任务配置

如果任务已被手工改过频率（或需要恢复默认值），加 `--update`：

```bash
python manage.py setup_core_periodic_tasks --update
```

不加 `--update` 时，已存在的任务保持原样，不会覆盖手工修改过的配置。

## 验证

```bash
python manage.py shell -c "from django_celery_beat.models import PeriodicTask; \
[print(p.name, p.task, p.enabled, p.interval or p.crontab) \
 for p in PeriodicTask.objects.filter(task__startswith='agent.tasks.')]"
```

也可以在 shell 里查看全部：

```bash
python manage.py shell -c "from django_celery_beat.models import PeriodicTask; \
[print(p.name, p.task, p.enabled, p.interval or p.crontab) for p in PeriodicTask.objects.all()]"
```

> 本仓库未挂载 Django Admin（`aiplatform/urls.py` 中 admin 路由为空）。

## 停用某个任务

先在 `agent/management/commands/setup_core_periodic_tasks.py` 的 `CORE_TASKS` 列表里移除该任务，再把库里已有的记录停用：

```bash
python manage.py shell -c "from django_celery_beat.models import PeriodicTask; \
print(PeriodicTask.objects.filter(name='hitl_timeout_sweep_every_5min').update(enabled=False))"
```

不要直接删除——`setup_core_periodic_tasks` 会在下次 beat 启动时重新创建缺失的任务。

## 依赖说明
- `refresh_stats_cache` 需要一个 `api.AdminUser` 账号来模拟管理员请求；没有配置管理员账号时任务会跳过，不影响服务。
- `dispatch_dw_offline_alert` 支持 webhook 渠道；IM 渠道属于可选扩展，未启用时自动跳过。
