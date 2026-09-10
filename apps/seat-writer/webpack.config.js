const { NxAppWebpackPlugin } = require('@nx/webpack/app-plugin');
const { join } = require('path');

module.exports = {
  output: {
    path: join(__dirname, 'dist'),
    clean: true,
    ...(process.env.NODE_ENV !== 'production' && {
      devtoolModuleFilenameTemplate: '[absolute-resource-path]',
    }),
  },
  // Nx's default externalDependencies:'all' node-externals scan misses
  // @confluentinc/kafka-javascript (its pnpm symlink layout doesn't get
  // recognized) -- bundling it breaks the native .node binding's runtime
  // path resolution (bindings.js resolves module_root from __dirname, which
  // is meaningless once webpack has inlined the file). Force it external
  // explicitly, merged with the plugin's own computed externals below.
  externals: [{ '@confluentinc/kafka-javascript': 'commonjs @confluentinc/kafka-javascript' }],
  plugins: [
    new NxAppWebpackPlugin({
      target: 'node',
      compiler: 'tsc',
      main: './src/main.ts',
      tsConfig: './tsconfig.app.json',
      assets: ['./src/assets'],
      optimization: false,
      outputHashing: 'none',
      generatePackageJson: false,
      sourceMap: true,
      mergeExternals: true,
    }),
  ],
};
