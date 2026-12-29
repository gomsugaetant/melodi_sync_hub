// @ts-nocheck
import { createApp } from '/static/base/melodiJS/index.js';
import { store } from './store.js';
import type { EdgeNodeRecord, SyncDlqRecord, SyncEventRecord, SyncHubStats } from './types.js';

const App = {
  delimiters: ['[[', ']]'],
  template: { el: '#tpl-melodi_sync_hub-root' },
  data() {
    return {
      activeTab: 'nodes' as 'nodes' | 'events' | 'dlq',
      search: '',
      searchTimer: null as number | null,
      perPage: 25,
      nodesPage: 1,
      eventsPage: 1,
      dlqPage: 1,
      showCreateForm: false,
      saving: false,
      generatedToken: '',
      nodeForm: { node_code: '', name: '', branch_id: '' },
    };
  },
  computed: {
    stats(): SyncHubStats {
      return store.state.stats;
    },
    nodes(): EdgeNodeRecord[] {
      return store.state.nodes;
    },
    nodesTotal(): number {
      return store.state.nodesTotal;
    },
    events(): SyncEventRecord[] {
      return store.state.events;
    },
    eventsTotal(): number {
      return store.state.eventsTotal;
    },
    dlqItems(): SyncDlqRecord[] {
      return store.state.dlqItems;
    },
    dlqTotal(): number {
      return store.state.dlqTotal;
    },
  },
  methods: {
    async refreshAll() {
      try {
        await store.dispatch('fetchStats');
        if (this.activeTab === 'nodes') {
          await store.dispatch('fetchNodes', {
            q: this.search,
            limit: this.perPage,
            offset: (this.nodesPage - 1) * this.perPage,
          });
        } else if (this.activeTab === 'events') {
          await store.dispatch('fetchEvents', {
            limit: this.perPage,
            offset: (this.eventsPage - 1) * this.perPage,
          });
        } else {
          await store.dispatch('fetchDlq', {
            limit: this.perPage,
            offset: (this.dlqPage - 1) * this.perPage,
          });
        }
      } catch (err) {
        window.melodi?.errorTracker?.captureException(err, { module: 'melodi_sync_hub' });
      }
    },
    switchTab(tab: 'nodes' | 'events' | 'dlq') {
      this.activeTab = tab;
      void this.refreshAll();
    },
    onSearchInput() {
      if (this.searchTimer !== null) window.clearTimeout(this.searchTimer);
      this.searchTimer = window.setTimeout(() => {
        this.nodesPage = 1;
        void this.refreshAll();
      }, 300);
    },
    onNodesPageChange(ev: CustomEvent<{ page: number }>) {
      this.nodesPage = ev?.detail?.page || 1;
      void this.refreshAll();
    },
    onEventsPageChange(ev: CustomEvent<{ page: number }>) {
      this.eventsPage = ev?.detail?.page || 1;
      void this.refreshAll();
    },
    onDlqPageChange(ev: CustomEvent<{ page: number }>) {
      this.dlqPage = ev?.detail?.page || 1;
      void this.refreshAll();
    },
    onPerPageChange(ev: CustomEvent<{ perPage: number }>) {
      this.perPage = ev?.detail?.perPage || 25;
      this.nodesPage = 1;
      this.eventsPage = 1;
      this.dlqPage = 1;
      void this.refreshAll();
    },
    openCreateNode() {
      this.nodeForm = { node_code: '', name: '', branch_id: '' };
      this.showCreateForm = true;
    },
    async submitCreateNode() {
      this.saving = true;
      try {
        const created = await store.dispatch('createNode', { ...this.nodeForm });
        if (created?.api_token) {
          this.generatedToken = created.api_token;
        }
        this.showCreateForm = false;
        await this.refreshAll();
      } catch (err) {
        window.melodi?.errorTracker?.captureException(err, { module: 'melodi_sync_hub' });
      } finally {
        this.saving = false;
      }
    },
    async rotateNodeToken(node: EdgeNodeRecord) {
      try {
        const updated = await store.dispatch('rotateToken', node.id);
        if (updated?.api_token) this.generatedToken = updated.api_token;
      } catch (err) {
        window.melodi?.errorTracker?.captureException(err, { module: 'melodi_sync_hub' });
      }
    },
    async toggleNodeStatus(node: EdgeNodeRecord) {
      try {
        const nextStatus = node.status === 'active' ? 'suspended' : 'active';
        await store.dispatch('updateNodeStatus', { nodeId: node.id, status: nextStatus });
        await this.refreshAll();
      } catch (err) {
        window.melodi?.errorTracker?.captureException(err, { module: 'melodi_sync_hub' });
      }
    },
    async removeNode(node: EdgeNodeRecord) {
      if (!window.confirm(`Supprimer la boutique "${node.name}" ?`)) return;
      try {
        await store.dispatch('deleteNode', node.id);
        await this.refreshAll();
      } catch (err) {
        window.melodi?.errorTracker?.captureException(err, { module: 'melodi_sync_hub' });
      }
    },
    async retryDlq(entry: SyncDlqRecord) {
      try {
        await store.dispatch('retryDlq', entry.id);
        await this.refreshAll();
      } catch (err) {
        window.melodi?.errorTracker?.captureException(err, { module: 'melodi_sync_hub' });
      }
    },
    async resolveDlq(entry: SyncDlqRecord) {
      try {
        await store.dispatch('resolveDlq', entry.id);
        await this.refreshAll();
      } catch (err) {
        window.melodi?.errorTracker?.captureException(err, { module: 'melodi_sync_hub' });
      }
    },
  },
  mounted() {
    void this.refreshAll();
  },
};

document.addEventListener('DOMContentLoaded', () => {
  const el = document.getElementById('melodi_sync_hub-app');
  if (el) {
    createApp(App).mount(el);
  }
});
