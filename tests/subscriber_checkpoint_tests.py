#!/usr/bin/env python3
"""Verify durable subscriber checkpoint save, recovery, and corruption rejection."""
import json
from pathlib import Path
import sys
import tempfile
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from tickraft_stream_client import load_checkpoint,save_checkpoint


def main():
    with tempfile.TemporaryDirectory(prefix="tickraft-cursor-") as folder:
        checkpoint=Path(folder)/"nested"/"cursor.json"
        assert load_checkpoint(checkpoint)==0
        for cursor in (0,1,17,2**32+3):
            save_checkpoint(checkpoint,cursor)
            assert load_checkpoint(checkpoint)==cursor
            assert json.loads(checkpoint.read_text())=={"schema":1,"cursor":cursor}
            assert not list(checkpoint.parent.glob(".tickraft-cursor-*"))
        invalid=['not json','{}','{"schema":1,"cursor":-1}',
                 '{"schema":1,"cursor":true}','{"schema":2,"cursor":3}',
                 '{"schema":1,"cursor":18446744073709551616}']
        for raw in invalid:
            checkpoint.write_text(raw)
            try:
                load_checkpoint(checkpoint)
            except (ValueError,TypeError,json.JSONDecodeError):
                pass
            else:
                raise AssertionError("accepted corrupted checkpoint "+raw)
        for cursor in (-1,2**64,True,1.5):
            try:
                save_checkpoint(checkpoint,cursor)
            except ValueError:
                pass
            else:
                raise AssertionError(f"accepted invalid cursor {cursor!r}")
    print("PASS atomic cursor checkpoint save/restart, malformed file rejection and range validation")


if __name__=="__main__":
    main()
