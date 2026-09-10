const { NxAppWebpackPlugin } = require('@nx/webpack/app-plugin');
const { join } = require('path');

module.exports = {
  // See apps/seat-writer/webpack.config.js -- Nx's default node-externals
  // scan misses @confluentinc/kafka-javascript's pnpm symlink layout, and
  // bundling it breaks its native .node binding's runtime path resolution.
  // Every app pulls it in transitively via @seatlock/messaging even when
  // unused directly.
  externals: [{ '@confluentinc/kafka-javascript': 'commonjs @confluentinc/kafka-javascript' }],
  output: {
    path: join(__dirname, 'dist'),
    clean: true,
    ...(process.env.NODE_ENV !== 'production' && {
      devtoolModuleFilenameTemplate: '[absolute-resource-path]',
    }),
  },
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
