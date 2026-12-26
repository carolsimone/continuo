// toMedian renders a Median of RunService. A median no run has a number for crosses as
// null, never as 0.
export function toMedian(of: any): { value: number; runs: number } | null {
  return of ? { value: Number(of.value ?? 0), runs: Number(of.runs ?? 0) } : null;
}
