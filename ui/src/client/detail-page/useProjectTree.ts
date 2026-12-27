import { useCallback, useEffect, useMemo, useState } from 'react';
import { buildProjectColors, listProjects, projectOfNode } from '../project-helpers';
import type { ScheduleGraph, Task } from '../types';

// The page's selected node, and the expanded projects of the run view's node
// table. A run with a single project always renders expanded: a lone project
// header would carry no information. It cannot close, so there is no
// handleProjectToggle then. The latest view's graph keeps its own open boxes
// and shares only the selection. When the run the address names changes (namedRunId), the
// selection is dropped and every project closes.
export function useProjectTree(activeGraph: ScheduleGraph | null, tasks: Task[], namedRunId: string | null) {
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null);
  const [expandedProjects, setExpandedProjects] = useState<Set<string>>(new Set());

  const projects = useMemo(
    () => listProjects(activeGraph?.nodes ?? [], tasks),
    [activeGraph, tasks],
  );
  const projectColors = useMemo(() => buildProjectColors(projects), [projects]);
  const effectiveExpandedProjects = useMemo(
    () => (projects.length <= 1 ? new Set(projects) : expandedProjects),
    [projects, expandedProjects],
  );

  // Selecting a node also expands its project in the node table, so the
  // selection is visible there.
  const handleNodeSelect = useCallback((nodeId: string | null) => {
    setSelectedNodeId(nodeId);
    if (nodeId) {
      const svc = projectOfNode(nodeId);
      setExpandedProjects((prev) => (prev.has(svc) ? prev : new Set([...prev, svc])));
    }
  }, []);

  const handleProjectToggle = useCallback((project: string) => {
    const isCollapsing = expandedProjects.has(project);
    setExpandedProjects((prev) => {
      const next = new Set(prev);
      if (next.has(project)) next.delete(project);
      else next.add(project);
      return next;
    });
    if (isCollapsing) {
      // Collapsing hides the project's nodes; a selection inside it would
      // point at a node no longer on screen.
      setSelectedNodeId((sel) => (sel && projectOfNode(sel) === project ? null : sel));
    }
  }, [expandedProjects]);

  useEffect(() => {
    setSelectedNodeId(null);
    setExpandedProjects(new Set());
  }, [namedRunId]);

  return {
    selectedNodeId, projects, projectColors, effectiveExpandedProjects,
    handleNodeSelect, handleProjectToggle: projects.length <= 1 ? undefined : handleProjectToggle,
  };
}
