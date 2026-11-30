// Quy tắc so khớp của exchange topic – cùng quy tắc với rabbitmq.TopicMatch bên Go.
// "*" khớp ĐÚNG MỘT từ, "#" khớp KHÔNG hoặc NHIỀU từ; các từ cách nhau bởi dấu chấm.

export function topicMatch(pattern: string, key: string): boolean {
  return match(pattern.split("."), key.split("."));
}

function match(p: string[], k: string[]): boolean {
  if (p.length === 0) return k.length === 0;
  const [head, ...rest] = p;
  if (head === "#") {
    for (let i = 0; i <= k.length; i++) if (match(rest, k.slice(i))) return true;
    return false;
  }
  if (k.length === 0) return false;
  return (head === "*" || head === k[0]) && match(rest, k.slice(1));
}

export const EVENT_TYPES = ["student.enrolled", "student.dropped"] as const;

export const TYPE_LABEL: Record<string, string> = {
  "student.enrolled": "đăng ký",
  "student.dropped": "hủy",
};
