function toAsciiLowercase(value: string): string {
  return value.replace(/[A-Z]/g, (char) => String.fromCharCode(char.charCodeAt(0) + 32));
}

export function parseSearchOffset(value: string | null): number {
  const offset = Number(value);
  return Number.isSafeInteger(offset) && offset >= 0 ? offset : 0;
}

export function appendSearchPage<T extends { id: string | number }>(items: T[], page: T[]): T[] {
  const ids = new Set(items.map((item) => item.id));
  return [...items, ...page.filter((item) => !ids.has(item.id))];
}

export function normalizeSearchQuery(value: string | null | undefined): string {
  if (!value) return "";
  return toAsciiLowercase(value.trim().replace(/\s+/g, " "));
}
