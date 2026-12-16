import { Component } from '@angular/core';
import { AgentHelpDocService, HelpDocTabKey } from '../../../../services/chat/agent-help-doc.service';

@Component({
  selector: 'app-agno-agent-quick-actions',
  templateUrl: './agno-agent-quick-actions.component.html',
  styleUrls: ['./agno-agent-quick-actions.component.less'],
})
export class AgnoAgentQuickActionsComponent {
  constructor(private helpDocService: AgentHelpDocService) {}

  openPlatformIntro(): void {
    this.openHelpDoc('qa-platform-intro');
  }

  fillSpecPrompt(): void {
    this.openHelpDoc('spec-analysis');
  }

  fillBugCheckPrompt(): void {
    this.openHelpDoc('knowledge-transform');
  }

  openTestcaseGenDoc(): void {
    this.openHelpDoc('testcase-gen');
  }

  fillKnowledgeBasePrompt(): void {
    this.openHelpDoc('test-agent');
  }

  openBugAgentDoc(): void {
    this.openHelpDoc('bug-agent');
  }

  openDevGuideDoc(): void {
    this.openHelpDoc('dev-guide');
  }

  openIntegrationDoc(): void {
    this.openHelpDoc('integration-doc');
  }

  private openHelpDoc(tab: HelpDocTabKey): void {
    this.helpDocService.requestOpenHelpDoc(tab);
  }
}
