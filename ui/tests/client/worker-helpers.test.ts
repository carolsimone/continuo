import { describe, it, expect } from 'vitest';
import { checkLabel, clockOffsetText, clockOffsetOff, isPaused, isStartUpCheck, isWatched, versionText } from '../../src/client/worker-helpers';

describe('clockOffsetText', () => {
  it('says how far ahead or behind continuo the worker clock is, with one decimal', () => {
    expect(clockOffsetText(2.14)).toBe('2.1 s ahead of continuo');
    expect(clockOffsetText(-0.44)).toBe('0.4 s behind continuo');
  });

  it('says in step under 0.05 s either way', () => {
    expect(clockOffsetText(0.049)).toBe('in step with continuo');
    expect(clockOffsetText(-0.02)).toBe('in step with continuo');
  });

  it('says not reported yet for a worker that has not reported one', () => {
    expect(clockOffsetText(null)).toBe('not reported yet');
  });
});

describe('clockOffsetOff', () => {
  it('is true only past 10 s either way, where the worker warns that its clock is off', () => {
    expect(clockOffsetOff(10)).toBe(false);
    expect(clockOffsetOff(10.1)).toBe(true);
    expect(clockOffsetOff(-12)).toBe(true);
    expect(clockOffsetOff(null)).toBe(false);
  });
});

describe('versionText', () => {
  it('names the version, or a build that is no release', () => {
    expect(versionText('0.27.0')).toBe('0.27.0');
    expect(versionText('')).toBe('not a release build');
  });
});

describe('the pause check', () => {
  it('is named the pause switch, and the worker watches it rather than runs it', () => {
    expect(checkLabel('pause')).toBe('Pause switch');
    expect(isWatched('pause')).toBe(true);
    expect(isStartUpCheck('pause')).toBe(false);
  });
});

describe('the maximum Job size check', () => {
  it('is named Maximum Job size, and the worker watches it rather than runs it', () => {
    expect(checkLabel('max_job_size')).toBe('Maximum Job size');
    expect(isWatched('max_job_size')).toBe(true);
    expect(isStartUpCheck('max_job_size')).toBe(false);
  });
});

describe('the file folder check', () => {
  it('is named File folder, and the worker runs it, at a fixed interval, rather than watches it', () => {
    expect(checkLabel('file_folder')).toBe('File folder');
    expect(isWatched('file_folder')).toBe(false);
    expect(isStartUpCheck('file_folder')).toBe(false);
  });
});

describe('the node telemetry check', () => {
  it('is named Node telemetry, is no start-up check, and has the time of its last run', () => {
    expect(checkLabel('node_telemetry')).toBe('Node telemetry');
    expect(isWatched('node_telemetry')).toBe(false);
    expect(isStartUpCheck('node_telemetry')).toBe(false);
  });
});

describe('isPaused', () => {
  it('is true only while the pause is the check that keeps the worker from work', () => {
    expect(isPaused({ ready: false, failed_check: 'pause' })).toBe(true);
    expect(isPaused({ ready: false, failed_check: 'policy_file' })).toBe(false);
    expect(isPaused({ ready: true, failed_check: '' })).toBe(false);
  });
});
