# 迁移指南：从自定义 CSS 到主题类

本文档展示如何将现有组件迁移到使用主题样式系统。

## 📋 迁移前 vs 迁移后对比

### 示例 1: 侧边栏标题

**迁移前**：
```html
<div class="agno-sidebar__label text-xs font-semibold uppercase tracking-wider text-muted">AgentOS</div>
```

```less
.agno-sidebar__label {
  letter-spacing: 0.06em;
  font-weight: 600;
  color: var(--agent-muted);
}
```

**迁移后**：
```html
<div class="theme-label">AgentOS</div>
```

✅ **优势**：
- 代码更简洁
- 无需编写 LESS
- 自动保持一致性

---

### 示例 2: 新建会话按钮

**迁移前**：
```html
<button class="agno-sidebar__new flex h-[34px] w-full items-center justify-start gap-2 rounded-[10px] bg-background px-2 text-[14px] font-[400] leading-[20px] text-primary transition-all duration-300 disabled:opacity-40 disabled:cursor-not-allowed">
  <svg>...</svg>
  <span>新建会话</span>
</button>
```

```less
.agno-sidebar__new {
  background-color: var(--agent-bg) !important;
  cursor: pointer;
  border: none !important;
  box-shadow: none !important;
  
  &:hover:not(:disabled) {
    background-color: var(--agent-bg) !important;
    box-shadow: none !important;
  }
  
  &:active:not(:disabled) {
    transform: scale(0.98);
  }
}
```

**迁移后**：
```html
<button class="theme-btn-primary" [disabled]="condition">
  <svg>...</svg>
  <span>新建会话</span>
</button>
```

✅ **优势**：
- HTML 更简洁
- 移除了 LESS 文件中的样式
- 自动处理所有状态

---

### 示例 3: 列表项

**迁移前**：
```html
<div class="agno-session-item group flex h-10 w-full items-center gap-2 rounded-md px-3 py-2 transition-all">
  <button class="agno-session-item__text flex min-w-0 flex-1 items-center bg-transparent text-left text-xs font-medium">
    <span>会话名称</span>
  </button>
</div>
```

```less
.agno-session-item {
  background-color: transparent;
  border: 1px solid transparent;
  
  &:hover {
    background-color: var(--agent-bg-secondary);
    border-color: rgba(255, 255, 255, 0.05);
  }
}

.agno-session-item__text {
  background: transparent !important;
  min-width: 0;
  max-width: 100%;
  color: var(--agent-text-secondary);
  
  span {
    display: block;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  
  &:hover {
    color: var(--agent-primary);
  }
}
```

**迁移后**：
```html
<div class="theme-list-item" [class.theme-list-item-selected]="isSelected">
  <button class="theme-list-item-text">
    <span>会话名称</span>
  </button>
</div>
```

✅ **优势**：
- 大幅简化代码
- 统一的交互效果
- 易于维护

---

### 示例 4: 输入框

**迁移前**：
```html
<div class="flex h-10 flex-1 items-center justify-between gap-2 rounded-lg border border-border bg-accent px-3 py-2 text-xs font-medium text-primary">
  <span class="truncate">{{ endpoint }}</span>
</div>
```

**迁移后**：
```html
<div class="theme-input">
  <span class="truncate">{{ endpoint }}</span>
</div>
```

---

## 🔄 迁移步骤

### 步骤 1: 识别可迁移的元素

查找以下模式：
- 重复的样式组合
- 组件特定的样式类（如 `.agno-sidebar__*`）
- 复杂的 Tailwind 类组合

### 步骤 2: 查找对应的主题类

参考 `src/theme/README.md` 找到对应的主题类。

### 步骤 3: 替换 HTML

将复杂的类名替换为主题类。

### 步骤 4: 清理 LESS 文件

移除不再需要的样式定义。

### 步骤 5: 测试

确保视觉效果和交互行为保持一致。

---

## 🎯 迁移检查清单

- [ ] 识别所有可迁移的元素
- [ ] 查找对应的主题类
- [ ] 更新 HTML 模板
- [ ] 清理 LESS 文件
- [ ] 测试视觉效果
- [ ] 测试交互状态（hover、active、disabled）
- [ ] 测试响应式布局
- [ ] 代码审查

---

## 💡 迁移技巧

### 1. 渐进式迁移

不需要一次性迁移所有组件，可以逐步进行：
1. 先迁移新组件
2. 再迁移常用组件
3. 最后迁移特殊组件

### 2. 保留特殊样式

如果组件有特殊需求，可以：
- 保留自定义 LESS
- 或组合使用主题类 + Tailwind 工具类

### 3. 使用组合

主题类可以与 Tailwind 工具类组合：

```html
<div class="theme-list-item flex items-center gap-2">
  <!-- 添加额外的布局 -->
</div>
```

---

## 📝 示例：完整组件迁移

### 迁移前

**HTML** (`agno-agent-sidebar.component.html`):
```html
<div class="flex flex-col gap-2">
  <div class="agno-sidebar__label text-xs font-semibold uppercase tracking-wider text-muted">AgentOS</div>
  <div class="flex w-full items-center gap-2">
    <div class="flex h-10 flex-1 items-center justify-between gap-2 rounded-lg border border-border bg-accent px-3 py-2 text-xs font-medium text-primary">
      <span class="truncate">{{ endpoint }}</span>
    </div>
    <button type="button" class="agno-sidebar__refresh flex h-10 w-10 shrink-0 items-center justify-center rounded-lg text-muted transition-all hover:bg-background hover:text-primary">
      <svg>...</svg>
    </button>
  </div>
</div>
```

**LESS** (`agno-agent-sidebar.component.less`):
```less
.agno-sidebar__label {
  letter-spacing: 0.06em;
  font-weight: 600;
  color: var(--agent-muted);
}

.agno-sidebar__refresh {
  border-radius: 6px;
  
  &:hover {
    background-color: var(--agent-bg);
  }
  
  &:active {
    transform: scale(0.95);
  }
}
```

### 迁移后

**HTML** (`agno-agent-sidebar.component.html`):
```html
<div class="theme-section">
  <div class="theme-label">AgentOS</div>
  <div class="flex w-full items-center gap-2">
    <div class="theme-input">
      <span class="truncate">{{ endpoint }}</span>
    </div>
    <button type="button" class="theme-btn-icon" aria-label="Refresh">
      <svg>...</svg>
    </button>
  </div>
</div>
```

**LESS** (`agno-agent-sidebar.component.less`):
```less
// 可以完全移除，或只保留组件特定的样式
```

✅ **结果**：
- HTML 代码减少 50%+
- LESS 代码减少 80%+
- 样式更统一
- 维护更容易
