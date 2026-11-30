// Kiểu dữ liệu nhận từ Dashboard API. EvRecord khớp với evidence.Record bên Go.

export type Status =
  | "queued" // Academic đã ghi vào outbox, chờ relay gửi
  | "published"
  | "received"
  | "processed"
  | "rejected"
  | "requeued"
  | "dead-lettered"
  | "duplicate" // nhận trùng, bị chặn nhờ idempotent consumer
  | "subscribed"; // consumer bắt đầu đọc queue (kèm binding ở kịch bản ii)

export type EventType = "student.enrolled" | "student.dropped";

export interface EvRecord {
  ts: string;
  service: string;
  instance: string;
  scenario: string; // "work" | "pubsub"
  queue?: string;
  event_id: string;
  event_type?: EventType | string;
  status: Status;
  redelivered?: boolean;
  note?: string;
  student_id?: string;
  course_id?: string;
  binding?: string;
  new_queue?: boolean;
}

export interface QueueInfo {
  name: string;
  messages_ready: number;
  messages_unacknowledged: number;
  consumers: number;
}

/** Một binding của exchange academic.events, đọc thẳng từ broker. */
export interface BindingInfo {
  queue: string;
  key: string;
}

export interface QueuesPayload {
  queues: QueueInfo[];
  bindings?: BindingInfo[];
  error?: string;
  outbox_pending?: number; // -1 = không hỏi được Academic
}

export type ConnState = "connecting" | "open" | "error";
