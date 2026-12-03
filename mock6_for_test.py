# Mock6: depth 1 = 42 rows (complete, exactly fills a cap of 42), depth 2 = 40-row children that are SUBSETS of the parent -> truncation is NEVER proven.
import http.server, json, urllib.parse, socketserver
EXT=list("ابپتثجچحخدذرزژسشصضطظعغفقکگلمنوهیآ")+list("0123456789")
def S(a): return [{"insCode":str(100000+EXT.index(a)*100+i),"lVal18AFC":a+EXT[i%43]+"ز","lVal30":"شرکت "+a+EXT[i%43]} for i in range(42)]
class H(http.server.BaseHTTPRequestHandler):
    protocol_version="HTTP/1.0"
    def log_message(self,*a): pass
    def send(self,o,c=200):
        b=json.dumps(o,ensure_ascii=False).encode(); self.send_response(c); self.send_header("Content-Type","application/json"); self.end_headers(); self.wfile.write(b)
    def do_GET(self):
        p=urllib.parse.unquote(self.path)
        if "GetInstrumentSearch/" in p:
            q=p.split("GetInstrumentSearch/")[1]
            if q=="فولاد": return self.send({"instrumentSearch":[{"insCode":"46348559193224090","lVal18AFC":"فولاد","lVal30":"فولاد مبارکه"}]})
            if len(q)==1 and q in EXT: return self.send({"instrumentSearch":S(q)})
            if len(q)==2 and q[0] in EXT and q[1] in EXT:
                rows=S(q[0]); j=EXT.index(q[1])
                keep=set(range(40)) if j<5 else set()
                keep |= {i for i in range(42) if i%43==j}
                return self.send({"instrumentSearch":[r for i,r in enumerate(rows) if i in keep]})
            if len(q)==3 and all(ch in EXT for ch in q[:2]):
                rows=S(q[0]); j=EXT.index(q[1]); keep=(set(range(40)) if j<5 else set())|{i for i in range(42) if i%43==j}
                par=[r for i,r in enumerate(rows) if i in keep]
                return self.send({"instrumentSearch":[r for r in par if q in r["lVal18AFC"]]})
            return self.send({"instrumentSearch":[]})
        self.send({},404)
class T(socketserver.ThreadingMixIn,http.server.HTTPServer): daemon_threads=True
T(("127.0.0.1",8770),H).serve_forever()
