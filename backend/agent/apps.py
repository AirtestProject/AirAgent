from django.apps import AppConfig
import logging

logger = logging.getLogger(__name__)


class AgentConfig(AppConfig):
    default_auto_field = 'django.db.models.BigAutoField'
    name = 'agent'
    
    def ready(self):
        import agent.signals
        
        # Start OBS StreamManager FFmpeg loop
        # from agent.obs_stream import check_ffmpeg, stream_mgr
        # if check_ffmpeg():
        #     stream_mgr.start_ffmpeg_loop()
        #     logger.info("OBS StreamManager: FFmpeg loop started automatically")
        # else:
        #     logger.warning(
        #         "OBS StreamManager: FFmpeg not available. "
        #         "OBS streaming features will not work. "
        #         "Install FFmpeg and restart to enable."
        #     )