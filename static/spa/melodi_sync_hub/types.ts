export interface EdgeNodeRecord {
  id: string;
  node_code: string;
  name: string;
  branch_id: string;
  status: string;
  is_online: boolean;
  app_version: string;
  last_push_seq: number;
  last_pull_seq: number;
  last_seen_at: string | null;
  api_token?: string;
}

export interface SyncEventRecord {
  seq_id: number;
  event_id: string;
  topic: string;
  direction: string;
  source_node_id: string;
  target_node_id: string | null;
  entity_type: string;
  entity_id: string;
  created_at: string | null;
}

export interface SyncDlqRecord {
  id: string;
  event_id: string;
  node_id: string;
  topic: string;
  error_code: string;
  error_message: string;
  attempts: number;
  status: string;
  created_at: string | null;
}

export interface SyncHubStats {
  total_nodes: number;
  active_nodes: number;
  online_nodes: number;
  open_dlq: number;
  total_events: number;
  max_seq_id: number;
}
