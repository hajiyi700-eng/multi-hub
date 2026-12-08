"""Portable local environment inventory and common document helpers."""
import argparse
import importlib.util
import json
import pathlib
import platform
import shutil
import sys

MODULES = ('pymupdf', 'fitz', 'docx', 'PIL', 'matplotlib', 'numpy', 'sympy', 'pandas', 'openpyxl', 'pyslang')
EXECUTABLES = ('pwsh', 'powershell', 'python', 'pdftotext', 'pdftoppm', 'mutool',
               'libreoffice', 'soffice', 'git', 'iverilog', 'vvp', 'yosys', 'xvlog', 'xsim')


def inventory():
    return {'python': sys.executable, 'python_version': platform.python_version(),
            'platform': platform.platform(),
            'modules': {m: importlib.util.find_spec(m) is not None for m in MODULES},
            'executables': {x: shutil.which(x) for x in EXECUTABLES},
            'notes': ['Inventory reflects this Python interpreter and current PATH only; tools elsewhere may exist.',
                      'PowerShell is not Bash: use PowerShell here-strings or script files, not << heredocs.',
                      'Text conversion is not OCR; scanned PDFs may require separate OCR.',
                      'Check program exit codes, not just tool transport status.']}


def pages(spec, count):
    if not spec:return list(range(count))
    selected=[]
    for part in spec.split(','):
        bounds=part.strip().split('-')
        if len(bounds)==1:start=end=int(bounds[0])
        elif len(bounds)==2:start,end=map(int,bounds)
        else:raise ValueError('page range must look like 1,3-5')
        if start<1 or end<start or end>count:raise ValueError(f'page range must be between 1 and {count}')
        for n in range(start-1,end):
            if n not in selected:selected.append(n)
    return selected


def pdf_info(source):
    import pymupdf as fitz
    with fitz.open(source) as doc:
        return {'path':str(source), 'pages':len(doc), 'encrypted':bool(doc.needs_pass),
                'text_chars_per_page':[len(page.get_text()) for page in doc]}


def pdf_text(source, target, selection):
    import pymupdf as fitz
    with fitz.open(source) as doc:
        indices=pages(selection,len(doc))
        sections=[f'--- Page {i+1} ---\n{doc[i].get_text()}' for i in indices]
    target.parent.mkdir(parents=True,exist_ok=True)
    target.write_text('\n'.join(sections),encoding='utf-8')
    return {'path':str(target),'pages':[i+1 for i in indices], 'characters':sum(len(s) for s in sections)}


def pdf_render(source, target_dir, selection, dpi):
    import pymupdf as fitz
    target_dir.mkdir(parents=True,exist_ok=True)
    with fitz.open(source) as doc:
        indices=pages(selection,len(doc));output=[]
        for i in indices:
            target=target_dir/f'page-{i+1:04d}.png'
            doc[i].get_pixmap(dpi=dpi,alpha=False).save(str(target));output.append(str(target))
    return {'files':output,'dpi':dpi}


def text_utf8(source, target, encoding):
    raw=source.read_bytes()
    if encoding=='auto':
        try:text=raw.decode('utf-8-sig');detected='utf-8-sig'
        except UnicodeDecodeError:text=raw.decode('gb18030');detected='gb18030'
    else:text=raw.decode(encoding);detected=encoding
    target.parent.mkdir(parents=True,exist_ok=True)
    target.write_text(text,encoding='utf-8')
    return {'path':str(target),'source_encoding':detected,'characters':len(text),
            'note':'Auto detects UTF-8 then tries GB18030; verify ambiguous source encoding.'}


def docx_info(source):
    from docx import Document
    doc=Document(source)
    return {'path':str(source),'paragraphs':len(doc.paragraphs),'tables':len(doc.tables),
            'inline_shapes':len(doc.inline_shapes),'text_characters':sum(len(p.text) for p in doc.paragraphs),
            'note':'Structural inspection only; does not validate layout or render pages.'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);commands=parser.add_subparsers(dest='command',required=True)
    commands.add_parser('env')
    p=commands.add_parser('pdf-info');p.add_argument('source',type=pathlib.Path)
    p=commands.add_parser('pdf-text');p.add_argument('source',type=pathlib.Path);p.add_argument('target',type=pathlib.Path);p.add_argument('--pages')
    p=commands.add_parser('pdf-render');p.add_argument('source',type=pathlib.Path);p.add_argument('target_dir',type=pathlib.Path);p.add_argument('--pages');p.add_argument('--dpi',type=int,default=150)
    p=commands.add_parser('text-utf8');p.add_argument('source',type=pathlib.Path);p.add_argument('target',type=pathlib.Path);p.add_argument('--encoding',default='auto')
    p=commands.add_parser('docx-info');p.add_argument('source',type=pathlib.Path)
    a=parser.parse_args()
    if a.command=='env':result=inventory()
    elif a.command=='pdf-info':result=pdf_info(a.source)
    elif a.command=='pdf-text':result=pdf_text(a.source,a.target,a.pages)
    elif a.command=='pdf-render':result=pdf_render(a.source,a.target_dir,a.pages,a.dpi)
    elif a.command=='text-utf8':result=text_utf8(a.source,a.target,a.encoding)
    else:result=docx_info(a.source)
    print(json.dumps(result,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
