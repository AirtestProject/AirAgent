/** @type {import('tailwindcss').Config} */
module.exports = {
  darkMode: ['class'],
  content: [
    './src/**/*.{html,ts}'
  ],
  theme: {
    extend: {
      colors: {
        primary: 'var(--agent-primary)',
        primaryAccent: 'var(--agent-primary-accent)',
        brand: 'var(--agent-brand)',
        background: {
          DEFAULT: 'var(--agent-bg)',
          secondary: 'var(--agent-bg-secondary)'
        },
        secondary: 'var(--agent-text-secondary)',
        border: 'var(--agent-border)',
        accent: 'var(--agent-accent)',
        muted: 'var(--agent-muted)',
        destructive: 'var(--agent-destructive)',
        positive: 'var(--agent-positive)'
      },
      fontFamily: {
        geist: 'var(--agent-font-body)',
        dmmono: 'var(--agent-font-mono)'
      },
      borderRadius: {
        xl: '10px',
        'button': '10px',
        'item': '10px'
      },
      boxShadow: {
        'agent': '0 1px 3px rgba(0,0,0,0.06)',
        'agent-lg': '0 4px 12px rgba(0,0,0,0.06)'
      },
      spacing: {
        'button-primary': '34px',
        'button-secondary': '40px',
        'input': '36px',
        'list-item': '34px'
      },
      fontSize: {
        'label': ['12px', { lineHeight: '18px', fontWeight: '400' }],
        'body': ['14px', { lineHeight: '20px', fontWeight: '400' }],
        'small': ['11px', { lineHeight: '16px', fontWeight: '400' }]
      }
    }
  },
  plugins: [],
  corePlugins: {
    preflight: false
  }
};
