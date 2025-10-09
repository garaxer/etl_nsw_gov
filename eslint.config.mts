import js from '@eslint/js';
import globals from 'globals';
import tseslint from 'typescript-eslint';

export const config = [
  {
    ignores: [
      'dist/**',
      'node_modules/**',
      'coverage/**',
      'logs/**',
      '**/*.d.ts',
      '.build/**',
    ],
  },
  js.configs.recommended,
  ...tseslint.configs.recommended,
  {
    languageOptions: {
      globals: {
        ...globals.node,
      },
      parser: tseslint.parser,
      parserOptions: {
        project: './tsconfig.json',
        tsconfigRootDir: import.meta.dirname,
      },
    },
    plugins: {
      '@typescript-eslint': tseslint.plugin,
    },
    rules: {
      // TypeScript specific rules
      '@typescript-eslint/no-unused-vars': [
        'warn',
        { argsIgnorePattern: '^_' },
      ],
      '@typescript-eslint/no-explicit-any': 'warn',
      '@typescript-eslint/explicit-function-return-type': 'warn',
      '@typescript-eslint/no-floating-promises': 'error',
      '@typescript-eslint/prefer-nullish-coalescing': 'warn',
      '@typescript-eslint/prefer-optional-chain': 'warn',
      
      // Functional Programming rules
      'prefer-const': 'error',
      'no-var': 'error',
      'no-param-reassign': 'error',
      
      // Consistency rules
      'consistent-return': 'error',
      'prefer-template': 'error',
      'object-shorthand': 'warn',
      
      // Code quality
      'no-console': 'warn',
      'no-debugger': 'error',
      'no-eval': 'error',
      
      // Style consistency
      'comma-dangle': ['warn', 'always-multiline'],
      'quotes': ['warn', 'single'],
      'semi': ['error', 'always'],
      'indent': ['warn', 2],
      'max-len': ['warn', { code: 120 }],
      'eol-last': 'warn',
    },
  },
  {
    files: ['**/*.test.ts', '**/__tests__/**/*.ts'],
    languageOptions: {
      globals: {
        ...globals.jest,
      },
    },
    rules: {
      'no-console': 'off',
      '@typescript-eslint/explicit-function-return-type': 'off',
      '@typescript-eslint/no-explicit-any': 'off',
    },
  },
];

export default config;
