import { describe, it, expect } from 'vitest';
import {
  buildProjectColors,
  listProjects,
  rollupStatus,
  projectOfNode,
} from '../../src/client/project-helpers';
import type { GraphNode, Task } from '../../src/client/types';

function node(id: string, status?: string): GraphNode {
  return { node_id: id, node_type: 'dbt-model', schedule_name: 'sched', status };
}

function task(nodeId: string, status: string): Task {
  const [project_name, schema_name, table_name] = nodeId.split('.');
  return {
    task_id: nodeId, project_name, schema_name, table_name,
    job_name: '', status, attempt: 0, max_retries: 0, created_at: null,
  };
}

describe('projectOfNode', () => {
  it('projectOfNode returns the first dotted segment', () => {
    expect(projectOfNode('service-2.analytics.table_new')).toBe('service-2');
  });
});

describe('rollupStatus', () => {
  it('applies failed > running > pending > skipped > succeeded > cancelled precedence', () => {
    expect(rollupStatus(['succeeded', 'failed', 'running'])).toBe('failed');
    expect(rollupStatus(['succeeded', 'running'])).toBe('running');
    expect(rollupStatus(['succeeded', 'pending'])).toBe('pending');
    expect(rollupStatus(['succeeded', 'skipped'])).toBe('skipped');
    expect(rollupStatus(['succeeded', 'cancelled'])).toBe('succeeded');
    expect(rollupStatus(['cancelled', 'cancelled'])).toBe('cancelled');
  });

  it('ranks queued and dispatched below running and above pending', () => {
    expect(rollupStatus(['queued', 'running'])).toBe('running');
    expect(rollupStatus(['succeeded', 'queued', 'dispatched'])).toBe('queued');
    expect(rollupStatus(['pending', 'dispatched'])).toBe('dispatched');
  });

  it('ranks stopping above running: a project being stopped reads stopping', () => {
    expect(rollupStatus(['running', 'stopping'])).toBe('stopping');
    expect(rollupStatus(['failed', 'stopping'])).toBe('failed');
    expect(rollupStatus(['succeeded', 'stopping'])).toBe('stopping');
    expect(rollupStatus(['queued', 'stopping'])).toBe('stopping');
  });

  it('reports a fully cascade-skipped project as skipped, not external', () => {
    expect(rollupStatus(['skipped', 'skipped'])).toBe('skipped');
  });

  it('falls back to external for unknown statuses and pending for empty input', () => {
    expect(rollupStatus(['external', 'external'])).toBe('external');
    expect(rollupStatus([])).toBe('pending');
  });
});

describe('buildProjectColors / listProjects', () => {
  it('assigns the same color to a project regardless of input order', () => {
    const a = buildProjectColors(['svc-b', 'svc-a', 'svc-c']);
    const b = buildProjectColors(['svc-c', 'svc-b', 'svc-a']);
    ['svc-a', 'svc-b', 'svc-c'].forEach((svc) => {
      expect(a.get(svc)).toBeDefined();
      expect(a.get(svc)).toBe(b.get(svc));
    });
    expect(new Set(a.values()).size).toBe(3);
  });

  it('listProjects unions graph nodes and tasks, sorted and deduped', () => {
    const projects = listProjects(
      [node('svc-b.s.x'), node('svc-a.s.y')],
      [task('svc-c.s.z', 'succeeded'), task('svc-a.s.y', 'succeeded')],
    );
    expect(projects).toEqual(['svc-a', 'svc-b', 'svc-c']);
  });
});
