"""Genera main.tex (cuerpo del reporte) a partir de streaming.ipynb ya ejecutado."""
import json, re

nb = json.load(open("streaming.ipynb"))

def limpia(t):
    t = t.replace("\r", "\n")
    lineas = []
    for l in t.split("\n"):
        l = re.sub(r"\[Stage \d+:[^\]]*\]", "", l).rstrip()
        if l.strip() == "" and (not lineas or lineas[-1] == ""):
            continue
        lineas.append(l)
    return "\n".join(lineas).strip()

def esc(s):
    for a, b in [("\\", r"\textbackslash{}"), ("_", r"\_"), ("&", r"\&"), ("%", r"\%"), ("#", r"\#"), ("$", r"\$")]:
        s = s.replace(a, b)
    return s

def md_inline(s):
    partes = re.split(r"(`[^`]+`)", s)
    r = ""
    for p in partes:
        if p.startswith("`"):
            r += r"\texttt{" + esc(p[1:-1]) + "}"
        else:
            r += re.sub(r"\*\*([^*]+)\*\*", lambda m: r"\textbf{" + esc(m.group(1)) + "}", esc(p)) if "**" not in p else re.sub(r"\*\*([^*]+)\*\*", lambda m: "@@B" + m.group(1) + "@@E", p)
    r = r.replace("@@B", r"\textbf{").replace("@@E", "}")
    return r

PRE = open("preambulo.tex", encoding="utf8").read()
out = [PRE, r"\begin{document}", open("portada.tex", encoding="utf8").read(),
       r"\tableofcontents", r"\newpage", open("intro.tex", encoding="utf8").read()]

for c in nb["cells"][1:]:
    src = "".join(c["source"])
    if c["cell_type"] == "markdown":
        if src.startswith("## "):
            titulo = src[3:].split("\n")[0]
            resto = "\n".join(src.split("\n")[1:]).strip()
            titulo = re.sub(r"`([^`]+)`", r"\1", titulo)
            out.append(r"\section{" + esc(re.sub(r"`", "", titulo)) + "}")
            if resto:
                out.append(md_inline(resto))
        else:
            out.append(md_inline(src))
        continue
    out.append(r"\textbf{Código:}" + "\n" + r"\begin{Verbatim}[fontsize=\footnotesize,breaklines=true,frame=single]" + "\n" + src + "\n" + r"\end{Verbatim}")
    salida = ""
    for o in c.get("outputs", []):
        if o["output_type"] == "stream" and o["name"] == "stdout":
            salida += "".join(o["text"])
    salida = limpia(salida)
    if salida:
        out.append(r"\textbf{Salida:}" + "\n" + r"\begin{Verbatim}[fontsize=\footnotesize,breaklines=true,frame=single]" + "\n" + salida + "\n" + r"\end{Verbatim}")

out.append(open("cierre.tex", encoding="utf8").read())
out.append(r"\end{document}")
open("main.tex", "w", encoding="utf8").write("\n\n".join(out))
print("main.tex listo")
