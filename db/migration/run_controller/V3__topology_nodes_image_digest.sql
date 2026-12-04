ALTER TABLE topology_nodes ADD COLUMN image_digest text DEFAULT '' NOT NULL;

COMMENT ON COLUMN topology_nodes.image_digest IS 'The digest (sha256:<64 hex>) of the image the node runs in, as its release named it beside image_tag; empty when the release named none. Every dispatch of a task of the node carries it, and execution-controller then names the image by digest.';
