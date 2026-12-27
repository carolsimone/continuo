import type { RunStatus } from '../../../src/server/generated/vocabulary.gen';

// A task of a run of the server below: the name of its node, which is of the project shop
// unless another is given, and its status.
interface TaskOfRun { node: string; status: string; project?: string; operation?: string }

interface RunOfServer { schedule: string; status: RunStatus; tasks: TaskOfRun[]; release: string | null }

const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status });

// A test names its runs with short words, where run-controller's ids are UUIDs. A word with a
// space or a slash in it is no id of a run.
const RUN_ID = /^[\w-]+$/;

// RunServer answers the ui's reads of runs from the runs it holds, as run-controller and the
// ui server do: a run it does not hold is 404 with no tasks and an empty graph, an id that is
// no run id is 400, Past runs are a page of the runs of a schedule that ended, newest first,
// and the schedule list has the newest run of each of the schedules in listed. A test changes
// runs and listed between two reads, and finds in reads the path of every read the page made.
// run-server.contract.test.ts holds these answers to those of the ui server.
export class RunServer {
  readonly runs = new Map<string, RunOfServer>();
  readonly listed = new Set(['daily']);
  reads: string[] = [];

  // add starts a run, which is the newest of its schedule. Each run has a node of its own
  // name, so a test sees which run a page shows.
  add(id: string, status: RunStatus, { schedule = 'daily', tasks, release = null }: Partial<RunOfServer> = {}) {
    this.runs.set(id, { schedule, status, release, tasks: tasks ?? [{ node: `node_of_${id}`, status }] });
  }

  end(id: string, status: RunStatus = 'succeeded') {
    const run = this.runs.get(id)!;
    this.runs.set(id, { ...run, status, tasks: run.tasks.map(task => ({ ...task, status })) });
  }

  readonly fetch = async (input: RequestInfo | URL): Promise<Response> => {
    const [path, query] = String(input).split('?');
    this.reads.push(path);
    const [, , kind, name = '', part] = path.split('/').map(decodeURIComponent);
    if (kind === 'schedules' && !name) return json({ schedules: [...this.listed].map(schedule => this.scheduleRow(schedule)) });
    if (kind === 'schedules' && part === 'runs') return json(this.pastRuns(name, new URLSearchParams(query)));
    if (kind === 'schedules' && part === 'graph') return json(this.scheduleGraph(name));
    if (kind === 'runs') return this.run(name, part);
    if (kind === 'nodes' && part) return json({ tasks: [] });
    return json({ nodes: [], edges: [] });
  };

  private scheduleRow(schedule: string) {
    const ids = [...this.runs].filter(([, run]) => run.schedule === schedule).map(([id]) => id);
    return { schedule_name: schedule, last_run_id: ids.at(-1) ?? null };
  }

  // The graph of a schedule has the nodes of its newest run.
  private scheduleGraph(schedule: string) {
    const newest = this.runs.get(this.scheduleRow(schedule).last_run_id ?? '');
    const nodes = (newest?.tasks ?? []).map(({ node, project = 'shop' }) => ({
      node_id: `${project}.marts.${node}`, node_type: 'dbt-model', schedule_name: schedule, dormant: false, last_run_at: null,
    }));
    return { nodes, edges: [], promotion_seq: 1 };
  }

  private pastRuns(schedule: string, page: URLSearchParams) {
    const ended = [...this.runs].filter(([, run]) => run.schedule === schedule && run.status !== 'running').reverse();
    const offset = Number(page.get('offset'));
    const rows = ended.slice(offset, offset + Number(page.get('limit')));
    return { runs: rows.map(([id, run]) => this.summary(id, run)), total_count: ended.length };
  }

  private summary(id: string, run: RunOfServer) {
    const ended = run.status !== 'running';
    return {
      run_id: id, schedule_name: run.schedule, status: run.status, failure_reason: null, release_id: run.release,
      created_at: '2026-09-01T10:00:00Z', started_at: '2026-09-01T10:00:01Z', completed_at: ended ? '2026-09-01T10:05:00Z' : null,
    };
  }

  private run(id: string, part: string | undefined): Response {
    if (!RUN_ID.test(id)) return json({ error: 'run_id must be a UUID' }, 400);
    const run = this.runs.get(id);
    if (!part) return run ? json(this.summary(id, run)) : json({ error: 'run not found' }, 404);
    if (part === 'attempts') return json({ attempts: [], total_count: 0 });
    const tasks = (run?.tasks ?? []).map(({ node, status, project = 'shop', operation = 'run' }) => ({
      task_id: `${id}-${node}`, project_name: project, schema_name: 'marts', table_name: node, job_name: node,
      status, attempt: 0, max_retries: 0, created_at: null, operation,
    }));
    if (part === 'tasks') return json({ tasks, total_count: tasks.length });
    return json({
      nodes: tasks.map(task => ({
        node_id: `${task.project_name}.marts.${task.table_name}`, node_type: 'dbt-model', schedule_name: run!.schedule, status: task.status,
      })),
      edges: [], run_promotion_seq: 1, latest_promotion_seq: 1,
    });
  }
}
