import { Component } from '@angular/core';
import { AgentChatStateService } from '../../../../services/chat/agent-chat-state.service';
import { AgentDetails } from '../../../../services/core/agent-os.types';

@Component({
  selector: 'app-agno-agent-entity-selector',
  templateUrl: './agno-agent-entity-selector.component.html',
  styleUrls: ['./agno-agent-entity-selector.component.less']
})
export class AgnoAgentEntitySelectorComponent {
  state$ = this.chatState.state$;

  constructor(
    private chatState: AgentChatStateService
  ) {}

  get entities(): { id: string; name: string }[] {
    const s = this.chatState.getState();
    const list = s.mode === 'team' ? s.teams : s.agents;
    return (list || []).map((e: { id: string; name?: string }) => ({ id: e.id, name: e.name || e.id }));
  }

  get currentValue(): string | null {
    const s = this.chatState.getState();
    return s.mode === 'team' ? s.teamId : s.agentId;
  }

  onSelect(id: string | null): void {
    const s = this.chatState.getState();
    if (s.mode === 'team') {
      this.chatState.setTeamId(id);
      this.chatState.setAgentId(null);
    } else {
      this.chatState.setAgentId(id);
      this.chatState.setTeamId(null);
    }
    this.chatState.setMessages([]);
    this.chatState.setSessionId(null);
    this.chatState.setSessions(null);
  }
}
