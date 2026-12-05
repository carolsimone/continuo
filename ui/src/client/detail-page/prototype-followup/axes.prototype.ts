// PROTOTYPE — throwaway: the three questions of the #1042 follow-up, each one
// URL search param on /schedule/<name>/latest.
//   ?legend=  where the focus legend goes (point 1)
//   ?width=   how the graph card and Past Runs share the width (point 4)
//   ?arrows=  how arrows from the `read from outside` row reach column 0 (point 2)
import type { ProtoAxis } from '../../PrototypeAxes.prototype';

export const LEGEND_AXIS: ProtoAxis = {
  param: 'legend',
  title: 'Legend',
  keys: ['ArrowLeft', 'ArrowRight'],
  options: [
    { key: 'A', name: 'One line under the search box' },
    { key: 'B', name: 'In the graph card header' },
    { key: 'C', name: 'Selected node card above Past Runs' },
    { key: 'today', name: 'Today: floating card, top right' },
  ],
};

export const WIDTH_AXIS: ProtoAxis = {
  param: 'width',
  title: 'Width',
  keys: ['[', ']'],
  options: [
    { key: 'A', name: 'Past Runs fixed at 320 px' },
    { key: 'B', name: 'Drag handle (double-click resets)' },
    { key: 'C', name: '320 px, with a Hide button' },
    { key: 'today', name: 'Today: graph 3 : Past Runs 2' },
  ],
};

export const ARROWS_AXIS: ProtoAxis = {
  param: 'arrows',
  title: 'Outside arrows',
  keys: ['-', '='],
  options: [
    { key: 'gutter', name: 'Enter each target from its left' },
    { key: 'today', name: 'Today: straight down' },
  ],
};
