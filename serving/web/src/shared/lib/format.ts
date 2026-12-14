export function timestamp(seconds: number) {
  const tenths = Math.round(Math.max(seconds, 0) * 10);
  const pieces = [Math.floor(tenths / 36000), Math.floor(tenths / 600) % 60, Math.floor(tenths / 10) % 60];
  return pieces.map(piece => String(piece).padStart(2, '0')).join(':') + `.${tenths % 10}`;
}

export const dateLabel = (value: string) => new Intl.DateTimeFormat(undefined, {
  month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit',
}).format(new Date(value));

export const byteLabel = (value: number) => value >= 1024 * 1024
  ? `${(value / (1024 * 1024)).toFixed(1)} MB` : `${Math.max(1, Math.round(value / 1024))} KB`;
