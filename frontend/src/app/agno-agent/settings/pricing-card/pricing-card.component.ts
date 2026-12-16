import { Component, EventEmitter, Input, Output } from '@angular/core';
import { PriceRow } from '../agno-agent-model-config/agno-agent-model-config.component';

@Component({
  selector: 'app-pricing-card',
  templateUrl: './pricing-card.component.html',
  styleUrls: ['./pricing-card.component.less'],
})
export class PricingCardComponent {
  @Input() rows: PriceRow[] = [];
  @Output() addRow = new EventEmitter<void>();
  @Output() removeRow = new EventEmitter<number>();

  trackByIndex(index: number): number {
    return index;
  }
}
