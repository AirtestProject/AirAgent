import { ChangeDetectionStrategy, ChangeDetectorRef, Component, ElementRef, EventEmitter, Input, OnDestroy, Output, ViewChild } from '@angular/core';
import { Subject, of } from 'rxjs';
import { catchError, debounceTime, distinctUntilChanged, finalize, map, switchMap, takeUntil, tap } from 'rxjs/operators';
import { UserSearchItem, UserService } from '../../../../services/core/user.service';

export type AgnoUserSearchDisplayMode = 'search' | 'selected';

@Component({
  selector: 'app-agno-user-search',
  templateUrl: './agno-user-search.component.html',
  styleUrls: ['./agno-user-search.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class AgnoUserSearchComponent implements OnDestroy {
  @Input() placeholder = '输入姓名后自动搜索';
  @Input() emptyText = '无匹配用户';
  @Input() selectedUsernames: readonly string[] = [];
  @Input() autoFocus = false;
  @Input() disabled = false;
  @Input() displayMode: AgnoUserSearchDisplayMode = 'search';
  @Input() selectedLabel = '';

  @Output() userSelect = new EventEmitter<UserSearchItem>();
  @Output() selectedClear = new EventEmitter<void>();
  @Output() searchError = new EventEmitter<unknown>();
  @Output() keywordChange = new EventEmitter<string>();

  @ViewChild('searchInput') private searchInput?: ElementRef<HTMLInputElement>;

  keyword = '';
  loading = false;
  searchFailed = false;
  results: UserSearchItem[] = [];

  private readonly destroy$ = new Subject<void>();
  private readonly keyword$ = new Subject<string>();

  constructor(
    private readonly userService: UserService,
    private readonly cdr: ChangeDetectorRef,
  ) {
    this.keyword$
      .pipe(
        map((keyword) => (keyword ?? '').trim()),
        debounceTime(280),
        distinctUntilChanged(),
        tap((keyword) => {
          this.searchFailed = false;
          this.results = [];
          this.loading = !!keyword;
          this.cdr.markForCheck();
        }),
        switchMap((keyword) => {
          if (!keyword) {
            return of([] as UserSearchItem[]);
          }
          return this.userService.searchUsers(keyword).pipe(
            catchError((error) => {
              this.searchFailed = true;
              this.searchError.emit(error);
              this.cdr.markForCheck();
              return of([] as UserSearchItem[]);
            }),
            finalize(() => {
              this.loading = false;
              this.cdr.markForCheck();
            }),
          );
        }),
        takeUntil(this.destroy$),
      )
      .subscribe((results) => {
        const selected = new Set(this.selectedUsernames);
        this.results = (results ?? []).filter((user) => !selected.has(user.username));
      });
  }

  onKeywordChange(keyword: string): void {
    this.keyword = keyword;
    this.keywordChange.emit(keyword);
    this.keyword$.next(keyword);
  }

  selectUser(user: UserSearchItem): void {
    if (this.disabled) {
      return;
    }
    this.userSelect.emit(user);
    this.keyword = '';
    this.results = [];
  }

  clearSelected(): void {
    this.selectedClear.emit();
    setTimeout(() => this.searchInput?.nativeElement.focus(), 0);
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }
}
