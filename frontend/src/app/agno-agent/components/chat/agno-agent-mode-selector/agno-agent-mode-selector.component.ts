import { Component } from '@angular/core';
import { AgentChatStateService } from '../../../../services/chat/agent-chat-state.service';

@Component({
  selector: 'app-agno-agent-mode-selector',
  templateUrl: './agno-agent-mode-selector.component.html',
  styleUrls: ['./agno-agent-mode-selector.component.less']
})
export class AgnoAgentModeSelectorComponent {
  state$ = this.chatState.state$;
  modes = [
    { value: 'agent', label: 'Agent' },
    { value: 'team', label: 'Team' }
  ];

  constructor(private chatState: AgentChatStateService) {}

  changeMode(mode: 'agent' | 'team'): void {
    const current = this.chatState.getState().mode;
    if (mode === current) return;
    this.chatState.setMode(mode);
    this.chatState.setAgentId(null);
    this.chatState.setTeamId(null);
    this.chatState.setSessionId(null);
    this.chatState.setMessages([]);
    this.chatState.setSessions(null);
    const s = this.chatState.getState();
    if (mode === 'agent' && s.agents?.length) {
      this.chatState.setAgentId(s.agents[0].id);
    } else if (mode === 'team' && s.teams?.length) {
      this.chatState.setTeamId(s.teams[0].id);
    }
  }
}
