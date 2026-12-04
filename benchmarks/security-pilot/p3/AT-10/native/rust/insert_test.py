# Inserts at10_test.rs at the end of `mod tests` in a2a-server/src/handler.rs (a2a-rs 7b6de5d). Usage: insert_test.py <tree> <test>
import sys
p = sys.argv[1] + "/a2a-server/src/handler.rs"
s = open(p).read()
anchor = "\n}\n\n#[cfg(test)]\nmod lag_coverage_tests {"
assert s.count(anchor) == 1
s = s.replace(anchor, "\n" + open(sys.argv[2]).read() + "}\n\n#[cfg(test)]\nmod lag_coverage_tests {")
open(p, "w").write(s)
