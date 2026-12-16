import { Component, EventEmitter, Input, Output } from '@angular/core';
import { getAppFeatures, getDefaultResourceSettingsTab } from '@config/app.config.helpers';
import { SettingsTabKey } from '../../../settings/settings.types';

@Component({
  selector: 'app-agno-agent-mobile-drawer',
  templateUrl: './agno-agent-mobile-drawer.component.html',
  styleUrls: ['./agno-agent-mobile-drawer.component.less'],
})
export class AgnoAgentMobileDrawerComponent {
  @Input() open = false;
  @Input() userName = '未登录';
  @Input() userAvatar = '';
  @Input() avatarInitials = '?';
  @Input() copyingToken = false;
  @Input() hasImApiDoc = false;

  @Output() closed = new EventEmitter<void>();
  @Output() newChat = new EventEmitter<void>();
  @Output() openSettings = new EventEmitter<SettingsTabKey>();
  @Output() openSystemAdmin = new EventEmitter<void>();
  @Output() openUserPreference = new EventEmitter<void>();
  @Output() openApiDoc = new EventEmitter<void>();
  @Output() copyToken = new EventEmitter<void>();
  @Output() logout = new EventEmitter<void>();

  readonly features = getAppFeatures();
  userMenuOpen = false;

  get showResourceCenter(): boolean {
    return this.features.resourceCenter && !!getDefaultResourceSettingsTab();
  }

  close(): void {
    this.userMenuOpen = false;
    this.closed.emit();
  }

  onMaskClick(): void {
    this.close();
  }

  onNewChat(): void {
    this.newChat.emit();
    this.close();
  }

  toggleUserMenu(): void {
    this.userMenuOpen = !this.userMenuOpen;
  }

  onResourceCenter(): void {
    const tab = getDefaultResourceSettingsTab();
    if (!tab) {
      return;
    }
    this.openSettings.emit(tab);
    this.close();
  }

  onHelpCenter(): void {
    this.openSettings.emit('basic');
    this.close();
  }

  onSystemAdmin(): void {
    this.openSystemAdmin.emit();
    this.close();
  }

  onCopyToken(): void {
    this.copyToken.emit();
  }

  onUserPreference(): void {
    this.userMenuOpen = false;
    this.openUserPreference.emit();
    this.close();
  }

  onApiDoc(): void {
    this.userMenuOpen = false;
    this.openApiDoc.emit();
  }

  onLogout(): void {
    this.userMenuOpen = false;
    this.logout.emit();
  }
}
