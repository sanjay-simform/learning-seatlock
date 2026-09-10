const { NxAppWebpackPlugin } = require('@nx/webpack/app-plugin');
const { join } = require('path');

module.exports = {
  // See apps/seat-writer/webpack.config.js -- Nx's default node-externals
  // scan misses @confluentinc/kafka-javascript's pnpm symlink layout, and
  // bundling it breaks its native .node binding's runtime path resolution.
  // Every app pulls it in transitively via @seatlock/messaging even when
  // unused directly. TypeORM has the same class of problem for a different
  // reason: it loads its DB driver via a runtime string (PlatformTools.load),
  // which webpack can't statically resolve into the bundle -- a well-known
  // TypeORM+webpack issue. Both typeorm and its driver must stay external.
  externals: [
    { '@confluentinc/kafka-javascript': 'commonjs @confluentinc/kafka-javascript' },
    { typeorm: 'commonjs typeorm' },
    { pg: 'commonjs pg' },
  ],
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
