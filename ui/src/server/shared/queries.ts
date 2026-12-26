// The queries of an attempt as the ui reports them, declared once for its server and
// client alike. Nothing here holds the text of a query, which continuo never keeps.

export interface ListedQuery {
  position: number;                 // its place among all the queries of the attempt, from 1
  kind: string;                     // its first SQL keyword, such as SELECT, or OTHER
  table: string | null;             // null when the node's runtime names none
  sent_after_milliseconds: number;  // from the start of the attempt's main container
  milliseconds: number;             // how long the runtime waited for the answer
  rows: number | null;              // null when the warehouse reported none
  before_code_start: boolean;       // sent before the node's code started
  failed: boolean;
}

// QueryTotals are the queries of one kind, added up.
export interface QueryTotals {
  kind: string;
  count: number;
  milliseconds: number;
  rows: number | null;
}
