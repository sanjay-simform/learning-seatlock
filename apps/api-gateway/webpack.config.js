const { NxAppWebpackPlugin } = require('@nx/webpack/app-plugin');
const { join } = require('path');

module.exports = {
  // See apps/seat-writer/webpack.config.js -- Nx's default node-externals
  // scan misses @confluentinc/kafka-javascript's pnpm symlink layout, and
  // bundling it breaks its native .node binding's runtime path resolution.
  // Every app pulls it in transitively via @seatlock/messaging even when
  // unused directly.
  // @nestjs/mapped-types (used by @nestjs/swagger's decorators) does a
  // try/catch dynamic require of class-transformer's internal storage path --
  // webpack tries to statically resolve BOTH branches and fails hard on
  // whichever one doesn't match this version, even though real Node's require
  // would just work. class-transformer must stay external too.
  externals: [
    { '@confluentinc/kafka-javascript': 'commonjs @confluentinc/kafka-javascript' },
    // A bare RegExp external defaults to a non-commonjs externalsType here and
    // generates invalid JS (`typeof class-transformer/cjs/storage`) -- must be
    // a function that explicitly says "commonjs". Covers both storage
    // subpaths (class-transformer/cjs/storage and class-transformer/storage),
    // not just the bare package.
    (ctx, callback) => {
      if (/^class-transformer(\/.*)?$/.test(ctx.request)) {
        return callback(null, `commonjs ${ctx.request}`);
      }
      callback();
    },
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
