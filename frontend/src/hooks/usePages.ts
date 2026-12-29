import { useEffect, useRef, useState } from 'react';
import type { PageFilter } from '../api/types';

const PAGE_SIZE = 50;

interface Page<T> {
  key: string;
  rows: T[];
  loading: boolean;
  error?: string;
  more: boolean;
}

/** Keep the interval fixed. Only the last row's unique ID advances the cursor.
 * A response belongs to the exact filter and lifetime that requested it. */
export function usePages<T>(filters: object, fetchPage: (page: PageFilter) => Promise<T[]>, id: (row: T) => string) {
  const key = JSON.stringify(filters);
  const [result, setResult] = useState<Page<T>>();
  const generation = useRef(0);
  const page = result?.key === key ? result : undefined;

  async function read(rows: T[]) {
    const ticket = ++generation.current;
    setResult({ key, rows, loading: true, more: false });
    try {
      const batch = await fetchPage({ limit: PAGE_SIZE, olderThan: rows.length ? id(rows[rows.length - 1]) : undefined });
      if (ticket === generation.current) {
        setResult({ key, rows: rows.concat(batch), loading: false, more: batch.length === PAGE_SIZE });
      }
    } catch (e) {
      if (ticket === generation.current) {
        setResult({ key, rows, loading: false, more: true, error: e instanceof Error ? e.message : 'Could not load records.' });
      }
    }
  }

  useEffect(() => {
    void read([]);
    return () => { generation.current++; };
  }, [key]);

  return {
    rows: page?.rows ?? [],
    loading: page?.loading ?? true,
    error: page?.error,
    more: page?.more ?? false,
    next: () => { if (page?.more) void read(page.rows); },
  };
}

export { PAGE_SIZE };
