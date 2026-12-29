// @ts-nocheck
import { createStore } from '/static/base/melodiJS/index.js';
import type { EdgeNodeRecord, SyncDlqRecord, SyncEventRecord, SyncHubStats } from './types.js';

const API_BASE = '/api/admin/melodi_sync_hub';

async function apiJson<T>(url: string, options: RequestInit = {}): Promise<T> {
  if (window.melodi?.api?.request) {
    return await window.melodi.api.request(url, options);
  }
  const res = await fetch(url, {
    credentials: 'same-origin',
    headers: { 'Content-Type': 'application/json', ...(options.headers || {}) },
    ...options,
  });
  return (await res.json()) as T;
}

export const store = createStore({
  state: {
    stats: {
      total_nodes: 0,
      active_nodes: 0,
      online_nodes: 0,
      open_dlq: 0,
      total_events: 0,
      max_seq_id: 0,
    } as SyncHubStats,
    nodes: [] as EdgeNodeRecord[],
    nodesTotal: 0,
    events: [] as SyncEventRecord[],
    eventsTotal: 0,
    dlqItems: [] as SyncDlqRecord[],
    dlqTotal: 0,
    loading: false,
  },
  mutations: {
    SET_LOADING(state: Record<string, unknown>, val: boolean) {
      state.loading = val;
    },
    SET_STATS(state: Record<string, unknown>, stats: SyncHubStats) {
      state.stats = stats;
    },
    SET_NODES(state: Record<string, unknown>, payload: { items: EdgeNodeRecord[]; total: number }) {
      state.nodes = payload.items;
      state.nodesTotal = payload.total;
    },
    SET_EVENTS(state: Record<string, unknown>, payload: { items: SyncEventRecord[]; total: number }) {
      state.events = payload.items;
      state.eventsTotal = payload.total;
    },
    SET_DLQ(state: Record<string, unknown>, payload: { items: SyncDlqRecord[]; total: number }) {
      state.dlqItems = payload.items;
      state.dlqTotal = payload.total;
    },
  },
  actions: {
    async fetchStats({ commit }: { commit: (m: string, p?: unknown) => void }) {
      const res = await apiJson<{ data?: SyncHubStats }>(`${API_BASE}/stats`);
      if (res?.data) commit('SET_STATS', res.data);
    },
    async fetchNodes(
      { commit }: { commit: (m: string, p?: unknown) => void },
      params: { q?: string; limit: number; offset: number }
    ) {
      commit('SET_LOADING', true);
      try {
        const qs = new URLSearchParams({
          limit: String(params.limit),
          offset: String(params.offset),
        });
        if (params.q) qs.set('q', params.q);
        const res = await apiJson<{ items?: EdgeNodeRecord[]; total?: number }>(`${API_BASE}/nodes?${qs.toString()}`);
        commit('SET_NODES', { items: res?.items || [], total: res?.total || 0 });
      } finally {
        commit('SET_LOADING', false);
      }
    },
    async fetchEvents(
      { commit }: { commit: (m: string, p?: unknown) => void },
      params: { limit: number; offset: number }
    ) {
      const qs = new URLSearchParams({ limit: String(params.limit), offset: String(params.offset) });
      const res = await apiJson<{ items?: SyncEventRecord[]; total?: number }>(`${API_BASE}/events?${qs.toString()}`);
      commit('SET_EVENTS', { items: res?.items || [], total: res?.total || 0 });
    },
    async fetchDlq(
      { commit }: { commit: (m: string, p?: unknown) => void },
      params: { limit: number; offset: number }
    ) {
      const qs = new URLSearchParams({ limit: String(params.limit), offset: String(params.offset) });
      const res = await apiJson<{ items?: SyncDlqRecord[]; total?: number }>(`${API_BASE}/dlq?${qs.toString()}`);
      commit('SET_DLQ', { items: res?.items || [], total: res?.total || 0 });
    },
    async createNode(_ctx: unknown, payload: { node_code: string; name: string; branch_id: string }) {
      const res = await apiJson<{ data?: EdgeNodeRecord }>(`${API_BASE}/nodes`, {
        method: 'POST',
        body: JSON.stringify(payload),
      });
      return res?.data || null;
    },
    async rotateToken(_ctx: unknown, nodeId: string) {
      const res = await apiJson<{ data?: EdgeNodeRecord }>(`${API_BASE}/nodes/${encodeURIComponent(nodeId)}/rotate-token`, {
        method: 'POST',
      });
      return res?.data || null;
    },
    async updateNodeStatus(_ctx: unknown, payload: { nodeId: string; status: string }) {
      await apiJson(`${API_BASE}/nodes/${encodeURIComponent(payload.nodeId)}/status`, {
        method: 'PUT',
        body: JSON.stringify({ status: payload.status }),
      });
    },
    async deleteNode(_ctx: unknown, nodeId: string) {
      await apiJson(`${API_BASE}/nodes/${encodeURIComponent(nodeId)}`, { method: 'DELETE' });
    },
    async retryDlq(_ctx: unknown, dlqId: string) {
      await apiJson(`${API_BASE}/dlq/${encodeURIComponent(dlqId)}/retry`, { method: 'POST' });
    },
    async resolveDlq(_ctx: unknown, dlqId: string) {
      await apiJson(`${API_BASE}/dlq/${encodeURIComponent(dlqId)}/resolve`, { method: 'POST' });
    },
  },
});
