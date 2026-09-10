// Own the key -> partition mapping ourselves rather than trust two different
// Kafka client libraries' built-in partitioners to agree. They don't:
// librdkafka's actual default ('consistent_random') is CRC32-based, kafkajs's
// murmur2 variants are a different hash family entirely, and even pairing
// librdkafka's 'murmur2_random' option with kafkajs's LegacyPartitioner
// (both nominally "Java-client-compatible") measurably disagreed in testing.
// Every producer -- seat-writer (via KafkaProducer), the seed script, and
// api-gateway's kafkajs ClientKafka -- MUST call this and pass the result as
// an explicit partition, never let a library hash the key for them.
//
// FNV-1a: simple, fast, good distribution. The algorithm choice doesn't
// matter for correctness (nothing outside this codebase needs to reproduce
// it) -- only that every producer here calls the same function.

export function partitionForKey(key: string, partitionCount: number): number {
  let hash = 0x811c9dc5; // FNV offset basis (32-bit)
  for (let i = 0; i < key.length; i++) {
    hash ^= key.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193); // FNV prime
  }
  // >>> 0 forces an unsigned 32-bit value before the modulo.
  return (hash >>> 0) % partitionCount;
}
