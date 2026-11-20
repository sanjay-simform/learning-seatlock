/** Thrown on a known wire type whose payload is malformed (proto3 decodes missing as ""/0). */
export class WaitingRoomCodecError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'WaitingRoomCodecError';
  }
}
