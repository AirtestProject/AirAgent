class OrchestratorRouter:
    """阻止 Django 对 orchestrator 库执行 migrate。"""

    def allow_migrate(self, db, app_label, model_name=None, **hints):
        if db == 'orchestrator':
            return False
        return None
