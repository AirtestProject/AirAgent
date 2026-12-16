# 主题样式系统使用指南

本主题系统基于 Tailwind CSS + CSS Variables，提供统一的组件样式类，让新页面开发时无需编写单独的 CSS 即可保持样式统一。

## 📁 文件结构

```
src/
├── theme/
│   ├── components.less    # 组件样式类（可复用）
│   ├── utilities.less     # 工具类样式
│   └── README.md          # 使用文档
├── agno-agent-theme.css   # 主题入口文件（已引入 components 和 utilities）
└── tailwind.config.js     # Tailwind 配置扩展
```

## 🎨 设计令牌（Design Tokens）

所有颜色、间距、字体等设计令牌通过 CSS Variables 定义在 `agno-agent-theme.css` 中：

```css
--agent-primary: #0f172a;          /* 主要文本颜色 */
--agent-bg: #ffffff;               /* 背景色 */
--agent-border: #e5e5e5;           /* 边框颜色 */
--agent-muted: #78716c;            /* 次要文本颜色 */
--agent-destructive: #dc2626;      /* 错误/危险色 */
--agent-positive: #16a34a;         /* 成功色 */
```

## 🧩 组件样式类

### 标题样式 (Labels)

```html
<!-- 侧边栏标题 -->
<div class="theme-label">AgentOS</div>
<div class="theme-label">Auth Token</div>
<div class="theme-label">历史会话</div>
```

**样式特性**：
- 字体大小：12px
- 字体粗细：400
- 内边距：px-3 py-2
- 颜色：muted

---

### 按钮样式

#### 主要按钮（新建任务/会话样式）

```html
<button class="theme-btn-primary">
  <svg>...</svg>
  <span>新建会话</span>
</button>
```

**样式特性**：
- 高度：34px
- 圆角：10px
- 字体大小：14px
- 字体粗细：400
- 自动处理 hover、active、disabled 状态

#### 图标按钮

```html
<button class="theme-btn-icon" aria-label="Refresh">
  <svg>...</svg>
</button>
```

**样式特性**：
- 尺寸：40x40px
- 圆角：6px
- 自动处理 hover、active 状态

---

### 输入框样式

#### 主要输入框

```html
<div class="theme-input">
  <span>{{ endpoint }}</span>
</div>
```

#### 次要输入框（文本显示）

```html
<div class="theme-input-text">
  {{ authTokenDisplay }}
</div>
```

**样式特性**：
- 高度：36px
- 圆角：6px
- 字体大小：14px
- 自动处理 focus、disabled 状态

---

### 列表项样式

#### 普通列表项

```html
<div class="theme-list-item">
  <button class="theme-list-item-text">
    <span>会话名称</span>
  </button>
</div>
```

#### 选中的列表项

```html
<div class="theme-list-item theme-list-item-selected">
  <button class="theme-list-item-text">
    <span>当前会话</span>
  </button>
</div>
```

**样式特性**：
- 高度：34px
- 圆角：10px
- 字体大小：14px
- 自动处理 hover 状态
- selected 状态有更深的背景色

---

### 文本样式

```html
<!-- 主要文本 -->
<span class="theme-text-primary">主要文本</span>

<!-- 次要文本 -->
<span class="theme-text-secondary">次要文本</span>

<!-- 小文本 -->
<span class="theme-text-small">小文本</span>
```

---

### 状态指示器

```html
<!-- 连接状态 -->
<span class="theme-status-connected"></span>
<span class="theme-status-disconnected"></span>
```

---

### 容器样式

```html
<!-- 区块容器 -->
<div class="theme-section">
  <div class="theme-label">标题</div>
  <!-- 内容 -->
</div>

<!-- 页面容器 -->
<div class="theme-container">
  <!-- 内容 -->
</div>
```

---

## 🛠️ 工具类

### 尺寸工具类

```html
<div class="h-button-primary">34px 高度</div>
<div class="h-button-secondary">40px 高度</div>
<div class="h-input">36px 高度</div>
<div class="h-list-item">34px 高度</div>
```

### 圆角工具类

```html
<div class="rounded-button">10px 圆角</div>
<div class="rounded-item">10px 圆角</div>
```

### 过渡动画

```html
<div class="transition-theme">统一过渡动画</div>
```

### 交互状态

```html
<div class="hover-bg-subtle">悬停时浅色背景</div>
<div class="hover-bg-selected">悬停时选中背景</div>
<div class="active-scale">点击时缩放</div>
<div class="active-scale-sm">点击时小缩放</div>
```

---

## 📝 使用示例

### 完整的侧边栏区块

```html
<div class="theme-section">
  <!-- 标题 -->
  <div class="theme-label">AgentOS</div>
  
  <!-- 输入框 -->
  <div class="flex w-full items-center gap-2">
    <div class="theme-input">
      <span class="truncate">{{ endpoint }}</span>
    </div>
    <button class="theme-btn-icon" aria-label="Refresh">
      <svg>...</svg>
    </button>
  </div>
  
  <!-- 状态 -->
  <div class="flex items-center gap-2 px-1">
    <span class="theme-status-connected"></span>
    <span class="theme-text-secondary">Connected</span>
  </div>
</div>
```

### 会话列表

```html
<div class="theme-section">
  <div class="theme-label">历史会话</div>
  
  <div class="flex flex-col gap-y-1">
    <!-- 普通项 -->
    <div class="theme-list-item">
      <button class="theme-list-item-text">
        <span>会话 1</span>
      </button>
    </div>
    
    <!-- 选中项 -->
    <div class="theme-list-item theme-list-item-selected">
      <button class="theme-list-item-text">
        <span>当前会话</span>
      </button>
    </div>
  </div>
</div>
```

---

## 🎯 最佳实践

### 1. 优先使用主题类

✅ **推荐**：
```html
<button class="theme-btn-primary">新建会话</button>
```

❌ **不推荐**：
```html
<button class="flex h-[34px] w-full items-center...">新建会话</button>
```

### 2. 组合使用 Tailwind 工具类

主题类可以与 Tailwind 工具类组合使用：

```html
<div class="theme-list-item flex items-center gap-2">
  <!-- 添加额外的布局类 -->
</div>
```

### 3. 特殊样式使用自定义 CSS

对于特殊需求，可以在组件的 `.less` 文件中添加自定义样式：

```less
.my-custom-component {
  // 特殊样式
  background: linear-gradient(...);
}
```

### 4. 保持一致性

- 相同功能的元素使用相同的主题类
- 间距使用 `gap-2`、`gap-4` 等标准间距
- 字体大小使用主题定义的尺寸

---

## 🔧 扩展主题

### 添加新的组件类

在 `src/theme/components.less` 中添加：

```less
@layer components {
  .theme-my-component {
    @apply ...;
    
    &:hover {
      // hover 样式
    }
  }
}
```

### 添加新的设计令牌

在 `src/agno-agent-theme.css` 中添加：

```css
.agno-agent-root {
  --agent-my-color: #ff0000;
}
```

然后在 `tailwind.config.js` 中扩展：

```js
colors: {
  myColor: 'var(--agent-my-color)'
}
```

---

## 📚 参考资源

- [Tailwind CSS 文档](https://tailwindcss.com/docs)
- [CSS Variables 文档](https://developer.mozilla.org/en-US/docs/Web/CSS/Using_CSS_custom_properties)
- [设计系统最佳实践](https://www.designsystems.com/)

---

## ❓ 常见问题

**Q: 如果主题类不满足需求怎么办？**  
A: 可以在组件的 `.less` 文件中添加自定义样式，或组合使用 Tailwind 工具类。

**Q: 如何修改主题颜色？**  
A: 修改 `agno-agent-theme.css` 中的 CSS Variables，所有使用该变量的地方会自动更新。

**Q: 主题类会影响性能吗？**  
A: 不会。Tailwind 的 JIT 模式只会生成实际使用的样式，主题类也是按需生成的。
