#!/usr/bin/python3 -I
# A release route's operator-records refresh: pct-refresh.py ROUTE fetches the provider's limits and eligibility pages, rewrites the route's two records with the rows for its tier and model, keeps each page's text beside them and prints {"limits": [...]} in the order of target.limits.
# --freeze ROUTE writes nothing and exits 1 unless every row is read, and otherwise also writes the freeze copies; --check ROUTE writes nothing and compares each row and value with them; --pages prints each page's status and text size.
# Run by /opt/percentes/release2/bin/refresh-<provider> as /usr/bin/python3 -I, reading configurations from PCT_CONFIGS and operator files from PCT_OPERATOR (default /opt/percentes/release2/configs and /opt/percentes/release2/operator).
import hashlib
import html.parser
import http.client
import json
import os
import re
import signal
import sys
import time
import urllib.error
import urllib.request

CONFIGS = os.environ.get("PCT_CONFIGS", "/opt/percentes/release2/configs")
OPERATOR = os.environ.get("PCT_OPERATOR", "/opt/percentes/release2/operator")
AGENT = "percentes-release2-refresh/1 (+https://percentes.ai)"
# The runner kills a route command at 30 s (statusTimeout in internal/evidence/status.go).
DEADLINE_S = 25
ATTEMPT_S = 8
MAX_BYTES = 8 << 20
# Below this a page holds no content: a script shell or an error page.
MIN_TEXT = 1000

# A route without URLs writes the fixed line instead of fetching.
PAGES = {
    "anthropic": {
        "limits": "https://platform.claude.com/docs/en/api/rate-limits",
        "eligibility": "https://platform.claude.com/docs/en/models/overview",
    },
    "bedrock": {
        "limits": "https://docs.aws.amazon.com/general/latest/gr/bedrock.html",
        "eligibility": "https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-anthropic-claude-sonnet-5-5.html",
    },
    "azure": {
        "limits": "https://learn.microsoft.com/en-us/azure/foundry/openai/quotas-limits",
        "eligibility": "https://learn.microsoft.com/en-us/azure/foundry/foundry-models/concepts/models-sold-directly-by-azure",
    },
    "baseten": {
        "limits": "https://docs.baseten.co/inference/model-apis/pricing-and-limits",
        "eligibility": "https://www.baseten.co/library/gpt-oss-120b",
    },
    "gemini": {
        "limits": "https://aistudio.google.com/docs/rate-limits.md",
        "eligibility": "https://aistudio.google.com/docs/models/gemini-3.8-flash.md",
    },
    "groq": {
        "limits": None,
        "eligibility": None,
    },
}
NOT_FETCHED = {
    "groq": {
        "limits": "Not re-read: https://console.groq.com/docs/rate-limits answers HTTP 403 to clients other than a browser (checked 22 October 2026). The limits are the values recorded at the freeze.\n",
        "eligibility": "Not re-read: https://console.groq.com/docs/model/openai/gpt-oss-120b answers HTTP 403 to clients other than a browser (checked 22 October 2026).\n",
    },
}
# The snapshot a public limit names as its source when its value is the page's. A limit with any other source
# (a console screenshot, an operator's setting) is never read from the page.
PAGE_SOURCE = {
    "anthropic": "anthropic-rate-limits.txt",
    "azure": "azure-quotas-limits.txt",
    "baseten": "baseten-pricing-and-limits.txt",
    "gemini": "google-rate-limits.txt",
}
# Routes that read another route's pages and write its record files, with their own configuration and operator file.
PROVIDER_OF = {"azure-R": "azure"}
REASON_NOT_READ = "the route's row was not found on the page at this retrieval"
REASON_NOT_NUMBER = "the route's row was found on the page at this retrieval but its value is not a number"
REASON_CONSOLE = "shown only in the account console"
REASON_OPERATOR = "set by the operator in the account console"
REASON_CONFIDENTIAL = "shown only in the account console"

# Lines searched under the header of a table with no heading after it.
SHORT_TABLE = 16
NUMBER = re.compile(r"\d{1,3}(?:,\d{3})+|\d+")
DOLLARS = re.compile(r"\$((?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?)")


class Text(html.parser.HTMLParser):
    """Visible text: no tags, attributes, scripts, styles or templates."""

    SKIP = {"script", "style", "noscript", "template", "svg", "head"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.depth = 0
        self.parts = []

    def handle_starttag(self, tag, attrs):
        if tag in self.SKIP:
            self.depth += 1

    def handle_endtag(self, tag):
        if tag in self.SKIP and self.depth:
            self.depth -= 1

    def handle_data(self, data):
        if not self.depth:
            self.parts.append(data)


def normal_lines(text):
    lines = (re.sub(r"\s+", " ", line).strip() for line in text.splitlines())
    return "\n".join(line for line in lines if line) + "\n"


def visible_text(raw):
    p = Text()
    p.feed(raw)
    p.close()
    return normal_lines("\n".join(p.parts))


FLIGHT_PUSH = re.compile(r'self\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]\)')
FLIGHT_SKIP = {"script", "style", "noscript", "template", "svg", "head", "title", "meta", "link"}
FLIGHT_BLOCK = {"div", "p", "section", "article", "main", "header", "footer", "nav", "aside", "ul", "ol", "li", "dl", "dt", "dd", "table", "tr", "td", "th", "h1", "h2", "h3", "h4", "h5", "h6", "hgroup", "pre", "blockquote", "br", "hr", "body", "html"}


def flight_rows(raw):
    """The rows of a Next.js server-rendered stream: id:json lines and T<hex length>, text rows."""
    data = "".join(json.loads(m) for m in FLIGHT_PUSH.findall(raw)).encode("utf-8")
    rows, i = {}, 0
    while i < len(data):
        colon = data.find(b":", i)
        if colon < 0:
            break
        rid = data[i:colon].decode("ascii", "replace")
        if not re.fullmatch(r"[0-9a-f]+", rid):
            nl = data.find(b"\n", i)
            if nl < 0:
                break
            i = nl + 1
            continue
        i = colon + 1
        if data[i:i + 1] == b"T":
            comma = data.find(b",", i)
            n = int(data[i + 1:comma], 16)
            rows[rid] = {"text": data[comma + 1:comma + 1 + n].decode("utf-8", "replace")}
            i = comma + 1 + n
            continue
        nl = data.find(b"\n", i)
        nl = len(data) if nl < 0 else nl
        line = data[i:nl].decode("utf-8", "replace")
        i = nl + 1
        if line[:1] in '[{"':
            try:
                rows[rid] = json.loads(line)
            except ValueError:
                pass
    return rows


def flight_text(raw):
    """The text a browser would render from a page whose HTML body is an empty shell."""
    rows = flight_rows(raw)
    parts, seen = [], set()

    def resolve(ref, inside):
        key = re.sub(r"^\$[LQ@]?", "", ref)
        if key in rows and key not in seen:
            seen.add(key)
            row = rows[key]
            if isinstance(row, dict) and set(row) == {"text"}:
                parts.append(row["text"])
            else:
                walk(row, inside)

    def walk(node, inside):
        if isinstance(node, str):
            if re.fullmatch(r"\$[LQ@]?[0-9a-f]+", node):
                resolve(node, inside)
            elif node.startswith("$$") and inside:
                parts.append(node[1:])
            elif not node.startswith("$") and inside:
                parts.append(node)
        elif isinstance(node, list):
            if len(node) >= 4 and node[0] == "$" and isinstance(node[1], str):
                if node[1] in FLIGHT_SKIP:
                    return
                block = node[1] in FLIGHT_BLOCK
                if block:
                    parts.append("\n")
                props = node[3] if isinstance(node[3], dict) else {}
                walk(props.get("children"), True)
                if block:
                    parts.append("\n")
            else:
                for item in node:
                    walk(item, inside)
        elif isinstance(node, dict):
            for key, value in node.items():
                if key not in ("className", "style", "href", "src", "m", "G", "P", "q", "i"):
                    walk(value, inside)

    root = rows.get("0")
    walk(root.get("t") if isinstance(root, dict) else root, False)
    return normal_lines("".join(parts))


def page_text(raw, content_type):
    """A page's text: plain text as sent, else the visible HTML, else the server-rendered stream."""
    if not content_type.lower().startswith("text/html"):
        return normal_lines(raw)
    text = visible_text(raw)
    if len(text) < MIN_TEXT and "self.__next_f" in raw:
        try:
            return flight_text(raw)
        except (ValueError, TypeError, KeyError, RecursionError):
            return text
    return text


class Page:
    def __init__(self, url, status, final, text):
        self.url, self.status, self.final, self.text = url, status, final, text

    def thin(self):
        return self.status != 200 or len(self.text) < MIN_TEXT


class Unreached(Exception):
    """No answer from the page's host, a body cut short, or a 5xx, after the retry."""


def late(signum, frame):
    raise TimeoutError("the page did not arrive in time")


def fetch_once(url, timeout, stop_at):
    req = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept": "text/html"})
    signal.signal(signal.SIGALRM, late)
    signal.setitimer(signal.ITIMER_REAL, max(stop_at - time.monotonic(), 0.001))
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            chunks, size = [], 0
            while True:
                chunk = resp.read1(1 << 16)
                if not chunk:
                    break
                size += len(chunk)
                if size > MAX_BYTES:
                    return resp.status, resp.geturl(), ""
                chunks.append(chunk)
            # A body closed before its Content-Length leaves resp.length above 0.
            if resp.length:
                raise http.client.IncompleteRead(b"".join(chunks), resp.length)
            status, final, headers = resp.status, resp.geturl(), resp.headers
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
    raw = b"".join(chunks).decode(headers.get_content_charset() or "utf-8", errors="replace")
    return status, final, page_text(raw, headers.get_content_type())


def fetch(url, stop_at=None):
    """One retry, inside the deadline. A 4xx is an answer: the page is reported thin, with no text."""
    stop_at = stop_at or time.monotonic() + DEADLINE_S
    last = None
    for attempt in range(2):
        left = stop_at - time.monotonic()
        if left <= 0:
            break
        try:
            return Page(url, *fetch_once(url, min(ATTEMPT_S, left), stop_at))
        except urllib.error.HTTPError as e:
            if e.code < 500:
                return Page(url, e.code, url, "")
            last = e
        except (urllib.error.URLError, OSError, http.client.HTTPException, LookupError) as e:
            last = e
    raise Unreached(f"{url}: {last}")


def cells_of(line):
    return [c.strip().replace("**", "") for c in line.strip().strip("|").split("|")]


def table_row(lines, header, key, n, end=None):
    """The n cells after key in the table under header, or None.

    The header is an exact run of lines, or one exact pipe-table line. It and the key each appear once in the
    table, and exactly n cells follow, the line after them holding no number.
    """
    if len(lines) and any(line.startswith("|") and cells_of(line) == header for line in lines):
        hits = [i for i, line in enumerate(lines) if line.startswith("|") and cells_of(line) == header]
        if len(hits) != 1:
            return None
        rows = []
        for line in lines[hits[0] + 1:]:
            if not line.startswith("|"):
                break
            rows.append(cells_of(line))
        found = [r for r in rows if r[:len(key)] == key]
        if len(found) != 1 or len(found[0]) != len(key) + n:
            return None
        return found[0][len(key):]
    hits = [i for i in range(len(lines) - len(header) + 1) if lines[i:i + len(header)] == header]
    if len(hits) != 1:
        return None
    table = lines[hits[0] + len(header):]
    if end is None:
        table = table[:SHORT_TABLE]
    else:
        for j, line in enumerate(table):
            if end.fullmatch(line):
                table = table[:j]
                break
    found = [j for j in range(len(table)) if table[j:j + len(key)] == key]
    if len(found) != 1:
        return None
    start = found[0] + len(key)
    cells = table[start:start + n]
    after = table[start + n:start + n + 1]
    if len(cells) != n or (after and NUMBER.fullmatch(after[0])):
        return None
    return cells


def numbers(cells, pattern=NUMBER):
    """The cells as positive numbers, or None unless each is exactly a number."""
    out = []
    for c in cells or []:
        m = pattern.fullmatch(c)
        if not m:
            return None
        v = float((m.group(1) if m.groups() else m.group(0)).replace(",", ""))
        if v <= 0:
            return None
        out.append(int(v) if v.is_integer() else v)
    return out or None


def found(rows, values, key, row, dims, nums):
    """A row found on the page is recorded as read; its dimensions take nums, or None where a cell is not a number."""
    rows[key] = row
    values.update(zip(dims, nums or [None] * len(dims)))


def join(*groups):
    return " || ".join(" | ".join(g) for g in groups)


def read_anthropic_limits(lines, tier):
    header = [tier + " tier", "Model", "Maximum requests per minute (RPM)", "Maximum input tokens per minute (ITPM)", "Maximum output tokens per minute (OTPM)"]
    rows, values = {}, {}
    cells = table_row(lines, header, ["Claude Sonnet 5.5"], 3, re.compile(r"\w+ tier"))
    if cells:
        found(rows, values, "rate limits", join(header, ["Claude Sonnet 5.5"] + cells), ("requests_per_minute", "input_tokens_per_minute", "output_tokens_per_minute"), numbers(cells))
    header = ["Usage tier", "Monthly spend cap"]
    cells = table_row(lines, header, [tier], 1)
    if cells and re.fullmatch(r"\$[\d,]+ USD", cells[0]):
        rows["monthly spend cap"] = join(header, [tier] + cells)
    shorter = [l for l in lines if l.startswith("You might hit rate limits over shorter time intervals.")]
    if len(shorter) == 1:
        rows["shorter windows"] = shorter[0]
    return rows, values


def read_azure_limits(lines, tier):
    header = [tier, "Model Name", "Deployment Type", "Requests Per Minute (RPM)", "Tokens Per Minute (TPM)"]
    rows, values = {}, {}
    key = ["gpt-6.1-sol", "GlobalStandard"]
    cells = table_row(lines, header, key, 2, re.compile(r"Tier \d"))
    if cells:
        found(rows, values, "rate limits", join(header, key + cells), ("requests_per_minute", "tokens_per_minute"), numbers(cells))
    return rows, values


def read_gemini_limits(lines, tier):
    header = ["Usage tier", "Spend rate limit (per 10 minutes)"]
    rows, values = {}, {}
    cells = table_row(lines, header, [tier], 1)
    if cells:
        found(rows, values, "spend rate limit", join(header, [tier] + cells), ("spend_per_window_usd",), numbers(cells, DOLLARS))
    return rows, values


def read_baseten_limits(lines, tier):
    header = ["Account tier", "RPM", "TPM"]
    rows, values = {}, {}
    cells = table_row(lines, header, [tier], 2)
    if cells:
        found(rows, values, "default limits", join(header, [tier] + cells), ("requests_per_minute", "tokens_per_minute"), numbers(cells))
    return rows, values


def labelled(lines, label, value, span):
    """value within the span lines after the one line equal to label."""
    hits = [i for i, line in enumerate(lines) if line == label]
    return len(hits) == 1 and value in lines[hits[0] + 1:hits[0] + 1 + span]


def read_anthropic_eligibility(lines, tier):
    rows = {}
    for label in ("Claude API ID", "Claude API alias"):
        if labelled(lines, label, "claude-sonnet-5-5", 8):
            rows[label] = label + " | claude-sonnet-5-5"
    return rows, {}


def read_azure_eligibility(lines, tier):
    rows = {}
    versions = [lines[i + 1] for i, line in enumerate(lines[:-1]) if line == "gpt-6.1-sol" and re.fullmatch(r"\(\d{4}-\d{2}-\d{2}\)", lines[i + 1])]
    if len(versions) == 1:
        rows["model version"] = "gpt-6.1-sol | " + versions[0]
    return rows, {}


# Markup on Google's model page: HTML tags and comments, {% %} section marks and --- lines.
GEMINI_MARKUP = re.compile(r"<[^>]*>|\{%.*?%\}|^---$")


def under(lines, label):
    """The first text in the three lines after the one line whose text is label, or None."""
    text = [GEMINI_MARKUP.sub("", line).strip("* ") for line in lines]
    if text.count(label) != 1:
        return None
    at = text.index(label) + 1
    return next((line for line in text[at:at + 3] if line), None)


def read_gemini_eligibility(lines, tier):
    rows = {}
    if under(lines, "Model code") == "`gemini-3.8-flash`":
        rows["model code"] = "Model code | gemini-3.8-flash"
    if lines.count("* Stable: `gemini-3.8-flash`") == 1:
        rows["stable version"] = "Stable | gemini-3.8-flash"
    updated = under(lines, "Latest update")
    if updated and re.search(r"\b20\d\d\b", updated):
        rows["latest update"] = "Latest update | " + updated
    return rows, {}


def read_baseten_eligibility(lines, tier):
    rows = {}
    for i, line in enumerate(lines[:-1]):
        if line == "GPT OSS 120B" and lines[i + 1] == "openai/gpt-oss-120b":
            rows["model"] = "GPT OSS 120B | openai/gpt-oss-120b"
            break
    return rows, {}


READERS = {
    "anthropic": {"limits": read_anthropic_limits, "eligibility": read_anthropic_eligibility},
    "azure": {"limits": read_azure_limits, "eligibility": read_azure_eligibility},
    "baseten": {"limits": read_baseten_limits, "eligibility": read_baseten_eligibility},
    "gemini": {"limits": read_gemini_limits, "eligibility": read_gemini_eligibility},
}
# Rows a page must give at the freeze, in record order.
ROW_KEYS = {
    "anthropic": {"limits": ["rate limits", "monthly spend cap", "shorter windows"], "eligibility": ["Claude API ID", "Claude API alias"]},
    "azure": {"limits": ["rate limits"], "eligibility": ["model version"]},
    "baseten": {"limits": ["default limits"], "eligibility": ["model"]},
    "gemini": {"limits": ["spend rate limit"], "eligibility": ["model code", "stable version", "latest update"]},
}


def limits_of(config_path):
    """Dimension, marking, source, value and operator_set of each target.limits entry, in file order."""
    out, in_target, in_limits = [], False, False
    with open(config_path, encoding="utf-8") as f:
        for line in f:
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            indent = len(line) - len(line.lstrip(" "))
            if indent == 0:
                in_target, in_limits = line.startswith("target:"), False
                continue
            if in_target and indent == 2:
                in_limits = line.strip() == "limits:"
                continue
            if in_limits:
                m = re.match(r"\s*-?\s*(dimension|marking|source|value|operator_set):\s*(\S+)", line)
                if m and m.group(1) == "dimension" and line.lstrip().startswith("-"):
                    out.append({"dimension": m.group(2).strip("\"'"), "marking": "public", "operator_set": False})
                elif m and out:
                    value = m.group(2).strip("\"'")
                    out[-1][m.group(1)] = value == "true" if m.group(1) == "operator_set" else value
    return out


def tier_of(route):
    """The tiers account_tier may name: the whole field, and for "<tier label> (<account type>)" the label too."""
    with open(os.path.join(OPERATOR, route + ".json"), encoding="utf-8") as f:
        field = json.load(f)["account_tier"]
    label, sep, rest = field.rpartition(" (")
    if sep and label and rest.endswith(")"):
        return [field, label]
    return [field]


def read_page(route, kind, page, tiers):
    """The rows and values of the tier that gives the most rows, the first on a tie."""
    if route not in READERS:
        return {}, {}
    lines = page.text.splitlines()
    best = ({}, {})
    for tier in tiers:
        rows, vals = READERS[route][kind](lines, tier)
        if len(rows) > len(best[0]):
            best = (rows, vals)
    return best


def merged_record(route, kind, rows, old):
    """The record's lines: each row as read, else as last recorded, else marked not read."""
    kept = {}
    for line in old.splitlines():
        key, sep, rest = line.partition(": ")
        if sep:
            kept[key] = rest
    out = []
    for key in ROW_KEYS[route][kind]:
        text = rows.get(key) or kept.get(key) or "not read"
        out.append(f"{key}: {text}\n")
    return "".join(out)


def write_atomic(path, text):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp, path)


def keep_page(folder, kind, page):
    """The whole page: a file per distinct text, and the newest full copy under a fixed name."""
    digest = hashlib.sha256(page.text.encode("utf-8")).hexdigest()
    try:
        store = os.path.join(folder, "pages")
        os.makedirs(store, exist_ok=True)
        copy = os.path.join(store, f"{kind}-{digest[:16]}.txt")
        if not os.path.exists(copy):
            write_atomic(copy, page.text)
        with open(os.path.join(store, "index.txt"), "a", encoding="utf-8") as f:
            f.write(f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} {kind} {digest} {len(page.text)} {page.status} {page.final}\n")
        if not page.thin():
            write_atomic(os.path.join(folder, kind + ".page.txt"), page.text)
    except OSError as e:
        print(f"{kind} page copy not kept: {e}", file=sys.stderr)
    return digest


def limit_lines(route, dims, values):
    out = []
    source = PAGE_SOURCE.get(route)
    for d in dims:
        entry = {"dimension": d["dimension"]}
        if d["marking"] == "confidential":
            entry["unavailable"] = REASON_CONFIDENTIAL
        elif d.get("source") == source and source:
            if values.get(d["dimension"]) is not None:
                entry["value"] = values[d["dimension"]]
            else:
                entry["unavailable"] = REASON_NOT_NUMBER if d["dimension"] in values else REASON_NOT_READ
        elif d.get("operator_set"):
            entry["unavailable"] = REASON_OPERATOR
        else:
            entry["unavailable"] = REASON_CONSOLE
        out.append(entry)
    return out


def refresh(name, freeze):
    dims = limits_of(os.path.join(CONFIGS, name + ".yaml"))
    if not dims:
        sys.exit("pct-refresh: no target.limits entries in the configuration")
    route = PROVIDER_OF.get(name, name)
    folder = os.path.join(OPERATOR, route)
    if route not in READERS:
        for kind, url in PAGES[route].items():
            text = NOT_FETCHED[route][kind] if url is None else fetch(url).text
            write_atomic(os.path.join(folder, kind + ".txt"), text)
        return {"limits": [{"dimension": d["dimension"], "unavailable": REASON_CONSOLE} for d in dims]}
    tiers = tier_of(name)
    stop_at = time.monotonic() + DEADLINE_S
    try:
        pages = {kind: fetch(url, stop_at) for kind, url in PAGES[route].items()}
    except Unreached as e:
        sys.exit(f"pct-refresh: not reached: {e}")
    values, records, missing = {}, {}, []
    for kind, page in pages.items():
        rows, vals = read_page(route, kind, page, tiers)
        values.update(vals)
        missing += [f"{kind} {k}" for k in ROW_KEYS[route][kind] if k not in rows]
        missing += [f"{kind} {d} value" for d, v in vals.items() if v is None]
        path = os.path.join(folder, kind + ".txt")
        old = ""
        if os.path.exists(path):
            with open(path, encoding="utf-8", errors="replace") as f:
                old = f.read()
        records[kind] = merged_record(route, kind, rows, old)
    if freeze and missing:
        sys.exit("pct-refresh: not read at the freeze: " + "; ".join(missing))
    for kind, text in records.items():
        write_atomic(os.path.join(folder, kind + ".txt"), text)
        if freeze:
            write_atomic(os.path.join(folder, kind + ".freeze.txt"), text)
    for kind, page in pages.items():
        digest = keep_page(folder, kind, page)
        print(f"{kind} {page.final} status {page.status} {len(page.text)} characters sha256 {digest}", file=sys.stderr)
    if missing:
        print("not read: " + "; ".join(missing), file=sys.stderr)
    return {"limits": limit_lines(route, dims, values)}


def check(name):
    """Writes nothing. Exit 1 on a row not read, a row unlike the freeze copy, or a value unlike the configuration."""
    dims = limits_of(os.path.join(CONFIGS, name + ".yaml"))
    tiers = tier_of(name)
    route = PROVIDER_OF.get(name, name)
    folder = os.path.join(OPERATOR, route)
    bad, values = 0, {}
    stop_at = time.monotonic() + DEADLINE_S
    for kind, url in PAGES[route].items():
        try:
            page = fetch(url, stop_at)
        except Unreached as e:
            print(f"{route} {kind}: NOT REACHED {e}")
            bad += 1
            continue
        rows, vals = read_page(route, kind, page, tiers)
        values.update(vals)
        print(f"{route} {kind}: {page.status} {len(page.text)} characters {page.final}")
        for d, v in vals.items():
            if v is None:
                print(f"{route} {kind} {d}: NOT A NUMBER")
                bad += 1
        path = os.path.join(folder, kind + ".freeze.txt")
        frozen = {}
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                frozen = dict(l.rstrip("\n").split(": ", 1) for l in f if ": " in l)
        for key in ROW_KEYS[route][kind]:
            if key not in rows:
                print(f"{route} {kind} {key}: NOT READ")
                bad += 1
            elif frozen.get(key) != rows[key]:
                print(f"{route} {kind} {key}: CHANGED\n  freeze {frozen.get(key)}\n  now    {rows[key]}")
                bad += 1
            else:
                print(f"{route} {kind} {key}: as frozen")
    for entry, d in zip(limit_lines(route, dims, values), dims):
        if "value" in entry and float(d.get("value", 0)) != entry["value"]:
            print(f"{route} {d['dimension']}: LIMIT recorded {d.get('value')} read {entry['value']}")
            bad += 1
    return 1 if bad else 0


def list_pages():
    bad = 0
    for route in ("anthropic", "azure", "baseten", "gemini"):
        for kind, url in PAGES[route].items():
            try:
                page = fetch(url)
                print(f"{page.status} {len(page.text)} {url}")
                bad += page.thin()
            except Unreached as e:
                print(f"000 0 {url}: {e}")
                bad += 1
    return 1 if bad else 0


def main():
    args = sys.argv[1:]
    if args == ["--pages"]:
        sys.exit(list_pages())
    freeze = bool(args) and args[0] == "--freeze"
    checking = bool(args) and args[0] == "--check"
    if freeze or checking:
        args = args[1:]
    if len(args) != 1 or PROVIDER_OF.get(args[0], args[0]) not in PAGES:
        sys.exit("pct-refresh: one route name required: " + ", ".join(sorted([*PAGES, *PROVIDER_OF])))
    if checking:
        if PROVIDER_OF.get(args[0], args[0]) not in READERS:
            sys.exit("pct-refresh: no rows are read for " + args[0])
        sys.exit(check(args[0]))
    sys.stdout.write(json.dumps(refresh(args[0], freeze)) + "\n")


if __name__ == "__main__":
    main()
