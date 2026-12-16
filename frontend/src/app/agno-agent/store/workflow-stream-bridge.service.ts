import { Injectable, OnDestroy, inject } from '@angular/core';
import { Subscription } from 'rxjs';
import { distinctUntilChanged, map } from 'rxjs/operators';
import { AgentChatStateService } from '../../services/chat/agent-chat-state.service';
import { WorkflowStreamStore } from './workflow-stream.store';

@Injectable({
  providedIn: 'root'
})
export class WorkflowStreamBridgeService implements OnDestroy {
  private readonly subscriptions = new Subscription();
  private readonly workflowStore = inject(WorkflowStreamStore);

  constructor(private chatState: AgentChatStateService) {
    this.subscriptions.add(
      this.chatState.state$
        .pipe(
          map((state) => state.sessionId),
          distinctUntilChanged()
        )
        .subscribe((sessionId) => {
          this.workflowStore.setActiveSession(sessionId);
        })
    );
  }

  ngOnDestroy(): void {
    this.subscriptions.unsubscribe();
  }
}
