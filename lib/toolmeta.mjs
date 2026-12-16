// What a client is told about each tool, and which tools an agent-first install does not list.
//
// Annotations are the MCP standard hints (readOnlyHint, destructiveHint, idempotentHint). A client can auto-approve a read-only
// tool and still ask before a destructive one. "Read-only" here means: changes nothing on the cluster and nothing of the user's
// (the tool's own local notification state does not count). A test requires an entry for every registered tool.
const READ = { readOnlyHint: true };
const ADD = { readOnlyHint: false, destructiveHint: false };           // creates something new, destroys nothing
const SET = { readOnlyHint: false, destructiveHint: false, idempotentHint: true }; // local settings
const DESTROY = { readOnlyHint: false, destructiveHint: true };        // can remove or overwrite

export const TOOL_ANNOTATIONS = {
  ssh_status: READ, ssh_read_file: READ, workdir_get: READ, slurm_status: READ, resource_check: READ, resource_report: READ,
  slurm_logs: READ, cluster_snapshot: READ, cluster_probe: READ, session_list: READ, cluster_info: READ, job_result: READ, job_wait: READ, slurm_watches: READ, template_list: READ, guide: READ,
  slurm_submit: ADD, session_start: ADD, session_exec: DESTROY, session_stop: DESTROY, slurm_submit_file: ADD, template_save: SET, workdir_set: SET, cluster_switch: SET,
  slurm_cancel: DESTROY, ssh_exec: DESTROY, ssh_write_file: DESTROY, ssh_edit_file: DESTROY, sync_files: DESTROY, ssh_interactive: DESTROY,
  terminal_start: DESTROY, terminal_read: READ, terminal_send: DESTROY, terminal_exec: DESTROY, terminal_stop: DESTROY,
};

// Tools an agent does not need once there is job_wait, slurm_submit's wait_s and a snapshot. They stay available with HPC_TOOLS=full.
// The terminal_* family and ssh_interactive are a human-driven tmux login (for a first Duo login): kept, but not listed by default.
export const LEAN_HIDDEN = new Set([
  'terminal_start', 'terminal_read', 'terminal_send', 'terminal_exec', 'terminal_stop', 'ssh_interactive',
  'template_save', 'template_list', 'resource_report', 'slurm_watches',
]);
