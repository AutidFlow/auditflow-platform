const paths = {
  dashboard: 'M3 3h7v10H3z M14 3h7v6h-7z M3 17h7v4H3z M14 13h7v8h-7z',
  log: 'M4 3h16v18H4z M8 8h8M8 12h8M8 16h5',
  alerts: 'M3 17h18l-2-4V9a7 7 0 00-14 0v4z M10 21h4',
  rules: 'M3 7h7m4 0h7M3 17h3m4 0h11M10 5h4v4h-4zM6 15h4v4H6z',
  reports: 'M4 21V3h10l6 6v12zM14 3v6h6M8 16v-2m4 2v-5m4 5v-3',
  access: 'M12 2 4 5v6q0 7 8 11 8-4 8-11V5z M9 11l2 2 4-4',
  operator: 'M2 20v-2q0-5 7-5t7 5v2M9 3a3.5 3.5 0 100 7 3.5 3.5 0 000-7M16 3a3.5 3.5 0 010 7m2 3q4 1 4 7',
  settings: 'M12 3a9 9 0 100 18 9 9 0 000-18M12 8a4 4 0 100 8 4 4 0 000-8M12 1v2m0 18v2M1 12h2m18 0h2',
  exit: 'M11 3H4v18h7m-1-9h11m-5-5 5 5-5 5',
  menu: 'M3 6h18M3 12h18M3 18h18',
  theme: 'M12 2a10 10 0 100 20 10 10 0 000-20M12 2v20M15 4v16M18 6v12',
  search: 'M10 3a7 7 0 100 14 7 7 0 000-14m5 12 6 6',
};

export default function Icon({ name }: { name: keyof typeof paths }) {
  return <svg width="19" height="19" viewBox="0 0 24 24" stroke="currentColor" strokeWidth="1.75"
    fill="none" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true"><path d={paths[name]} /></svg>;
}

export function Brand() {
  return <div className="brand">
    <svg width="36" height="36" viewBox="0 0 36 36" fill="currentColor" aria-hidden="true">
      <path d="M1 29 13 5h11L12 29zM16 29l8-16 11 16H24l-2-4-2 4z" />
    </svg>AuditFlow
  </div>;
}
