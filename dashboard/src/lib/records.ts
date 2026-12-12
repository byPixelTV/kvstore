export type AccessKey = {
  name: string;
  read: boolean;
  write: boolean;
  manage: boolean;
  namespaces: string[];
};

// Keep ambiguous names visible and round-trip control characters through HTML inputs.
export function literal(name: string) {
  if (!/^"|^\s|\s$|[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/u.test(name)) return name;
  return JSON.stringify(name).replace(/[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/gu, char =>
    char.split('').map(unit => '\\u' + unit.charCodeAt(0).toString(16).padStart(4, '0')).join(''));
}

export function grants(user: AccessKey) {
  return [user.read && 'Read', user.write && 'Write', user.manage && 'Manage'].filter(Boolean).join(' / ');
}

export type Row = {
  key: string;
  revision: string;
  expires: string;
  size: number;
  preview: string;
  encoding: 'text' | 'base64';
};

export type Target = { namespace: string; key: string };
export type Review = {
  token: string;
  items: (Target & { detail: string })[];
};
export type Outcome = Target & { detail: string; applied: boolean };

export function bytes(size: number) {
  if (size < 1024) return size + ' B';
  if (size < 1024 * 1024) return (size / 1024).toFixed(1) + ' KiB';
  return (size / (1024 * 1024)).toFixed(1) + ' MiB';
}
