// ESLint flat config: the recommended rules for plain CommonJS on Node.
import js from '@eslint/js';

const nodeGlobals = Object.fromEntries(
  [
    'process', 'Buffer', 'console', 'setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'setImmediate',
    'URL', 'fetch', 'AbortController', 'AbortSignal', 'structuredClone', '__dirname', '__filename',
  ].map((g) => [g, 'readonly']),
);

export default [
  { ignores: ['node_modules/**', 'coverage/**'] },
  js.configs.recommended,
  {
    files: ['**/*.js'],
    languageOptions: { ecmaVersion: 2023, sourceType: 'commonjs', globals: nodeGlobals },
    rules: {
      'no-console': 'error',
      'no-unused-vars': ['error', { argsIgnorePattern: '^_' }],
      strict: ['error', 'global'],
      eqeqeq: 'error',
    },
  },
];
