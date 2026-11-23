// Pure domain types for the checkout saga. Independent of the protobuf wire types in
// @seatlock/contracts (proto/seatlock/v1/saga.proto) — the workflow codec maps between them.
// paymentId (= orderId) and refundId (= `${orderId}:refund:${reason}`) are derived by the codec,
// not carried here; PSP refund idempotency is keyed by refundId.

export type OrderStatus =
  | 'PENDING_PAYMENT'
  | 'PAID'
  | 'CONFIRMED'
  | 'PAYMENT_FAILED'
  | 'REFUNDING'
  | 'REFUNDED'
  | 'REFUND_STUCK'
  | 'FAILED';

/** Statuses after which a new StartCheckout for the same hold is allowed. CONFIRMED is NOT
 * here: a performance cancellation can still refund it. "Terminal" only for that StartCheckout
 * gate: REFUND_STUCK can still resolve to REFUNDED via a successful RefundResult for its
 * refundReason (a requeued dead-lettered refund). */
export const TERMINAL_ORDER_STATUSES: readonly OrderStatus[] = [
  'PAYMENT_FAILED',
  'REFUNDED',
  'REFUND_STUCK',
  'FAILED',
];

export type RefundReason = 'PAYMENT_UNKNOWN' | 'HOLD_LOST' | 'PERFORMANCE_CANCELLED' | 'LATE_PAYMENT';

/** DECLINED: PSP declined the charge. NOT_CHARGED: a refund found no charge to reverse. */
export type OrderFailureReason = 'DECLINED' | 'NOT_CHARGED';

export interface Order {
  readonly status: OrderStatus;
  readonly performanceId: string;
  readonly holdId: string;
  readonly paymentToken: string;
  readonly amountCents: number;
  /** Latest charge attempt issued (1-based; 0 before the first PaymentRequested). */
  readonly attempt: number;
  /** A PaymentSucceeded was recorded. Decides whether a late SUCCEEDED is a duplicate or a
   * charge that must be refunded (never leak a charge). */
  readonly chargeObserved: boolean;
  /** Reason of the latest RefundRequested; set while REFUNDING and after. */
  readonly refundReason?: RefundReason;
}

/** All orders known to this partition, keyed by orderId. */
export type SagaState = Readonly<Record<string, Order>>;

// --- Inputs (saga commands + seat facts from events.v1) ---

export interface StartCheckout {
  readonly type: 'StartCheckout';
  readonly orderId: string;
  readonly performanceId: string;
  readonly holdId: string;
  readonly paymentToken: string;
  readonly amountCents: number;
}

export interface PaymentResult {
  readonly type: 'PaymentResult';
  readonly orderId: string;
  readonly outcome: 'SUCCEEDED' | 'DECLINED';
}

export interface RefundResult {
  readonly type: 'RefundResult';
  readonly orderId: string;
  readonly outcome: 'SUCCEEDED' | 'NOT_CHARGED';
  /** The RefundRequested reason this result answers (echoed by the PSP adapter). */
  readonly reason: RefundReason;
}

export interface PaymentTimeoutElapsed {
  readonly type: 'PaymentTimeoutElapsed';
  readonly orderId: string;
  readonly attempt: number;
}

export interface RefundGaveUp {
  readonly type: 'RefundGaveUp';
  readonly orderId: string;
  /** The reason of the dead-lettered refund: only the refund currently owed can get stuck. */
  readonly reason: RefundReason;
}

export interface ReservationConfirmedFact {
  readonly type: 'ReservationConfirmed';
  readonly performanceId: string;
  readonly seatIds: readonly string[];
  readonly holdId: string;
}

export interface HoldConfirmRejectedFact {
  readonly type: 'HoldConfirmRejected';
  readonly performanceId: string;
  readonly holdId: string;
}

export interface HoldExpiredFact {
  readonly type: 'HoldExpired';
  readonly performanceId: string;
  readonly seatIds: readonly string[];
  readonly holdId: string;
}

export interface PerformanceCancelledFact {
  readonly type: 'PerformanceCancelled';
  readonly performanceId: string;
  readonly seatIds: readonly string[];
}

export type SeatFact =
  | ReservationConfirmedFact
  | HoldConfirmRejectedFact
  | HoldExpiredFact
  | PerformanceCancelledFact;

export type SagaInput =
  | StartCheckout
  | PaymentResult
  | RefundResult
  | PaymentTimeoutElapsed
  | RefundGaveUp
  | SeatFact;

// --- Events (facts; every one carries orderId + performanceId) ---

interface OrderRef {
  readonly orderId: string;
  readonly performanceId: string;
}

export interface CheckoutStarted extends OrderRef {
  readonly type: 'CheckoutStarted';
  readonly holdId: string;
  readonly paymentToken: string;
  readonly amountCents: number;
}
export interface PaymentRequested extends OrderRef {
  readonly type: 'PaymentRequested';
  readonly attempt: number;
}
export interface PaymentSucceeded extends OrderRef {
  readonly type: 'PaymentSucceeded';
}
export interface PaymentFailed extends OrderRef {
  readonly type: 'PaymentFailed';
  readonly reason: 'DECLINED';
}
export interface PaymentUnknown extends OrderRef {
  readonly type: 'PaymentUnknown';
}
export interface ConfirmRequested extends OrderRef {
  readonly type: 'ConfirmRequested';
  readonly holdId: string;
}
export interface OrderConfirmed extends OrderRef {
  readonly type: 'OrderConfirmed';
  /** Seats of the confirmed hold, from the ReservationConfirmed input (same order). */
  readonly seatIds: readonly string[];
}
export interface RefundRequested extends OrderRef {
  readonly type: 'RefundRequested';
  readonly reason: RefundReason;
}
export interface OrderRefunded extends OrderRef {
  readonly type: 'OrderRefunded';
}
export interface RefundStuck extends OrderRef {
  readonly type: 'RefundStuck';
}
export interface OrderFailed extends OrderRef {
  readonly type: 'OrderFailed';
  readonly reason: OrderFailureReason;
}

export type SagaEvent =
  | CheckoutStarted
  | PaymentRequested
  | PaymentSucceeded
  | PaymentFailed
  | PaymentUnknown
  | ConfirmRequested
  | OrderConfirmed
  | RefundRequested
  | OrderRefunded
  | RefundStuck
  | OrderFailed;

// --- Effects (what the host must do after appending events; idempotent downstream) ---

export interface ChargeEffect extends OrderRef {
  readonly type: 'Charge';
  readonly paymentToken: string;
  readonly amountCents: number;
  readonly attempt: number;
}
/** Arm the payment timeout for this attempt; the delay is the host's config. */
export interface TimeoutEffect extends OrderRef {
  readonly type: 'Timeout';
  readonly attempt: number;
}
export interface ConfirmEffect extends OrderRef {
  readonly type: 'Confirm';
  readonly holdId: string;
}
export interface RefundEffect extends OrderRef {
  readonly type: 'Refund';
  readonly reason: RefundReason;
}

export type Effect = ChargeEffect | TimeoutEffect | ConfirmEffect | RefundEffect;
