// @confluentinc/kafka-javascript builds its CJS module.exports via object
// spread (`module.exports = {...RdKafka, RdKafka, KafkaJS}`), which Node's
// ESM named-export detection cannot statically analyze. A named
// `import { X } from '@confluentinc/kafka-javascript'` type-checks fine (tsc
// only reads the .d.ts) but THROWS at real Node runtime. Default-import once,
// here, and destructure — every other file in this project must import
// runtime values (classes/consts) from THIS module, never from the package
// directly. `import type` is unaffected (types are erased before runtime) and
// may still come straight from the package.
import pkg from '@confluentinc/kafka-javascript';

export const { HighLevelProducer, KafkaConsumer, AdminClient, CODES, OffsetSpec } = pkg;
