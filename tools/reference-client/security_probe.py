"""Locked official Java schema and unsupported-native-mechanism negative probe."""
import argparse
import os
from pathlib import Path
import subprocess
import fetch

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--java-home',type=Path,required=True)
    args=parser.parse_args()
    root=Path(__file__).resolve().parents[2]
    jars=fetch.verify(root/'target/reference/jars')
    classes=root/'target/reference/security-schema';classes.mkdir(parents=True,exist_ok=True)
    suffix='.exe' if os.name=='nt' else ''
    classpath=os.pathsep.join(map(str,jars))
    subprocess.run([str(args.java_home/'bin'/('javac'+suffix)),'-cp',classpath,'-d',str(classes),str(Path(__file__).with_name('SecuritySchemaProbe.java'))],check=True)
    result=subprocess.run([str(args.java_home/'bin'/('java'+suffix)),'-cp',str(classes)+os.pathsep+classpath,'SecuritySchemaProbe'],check=True,capture_output=True,text=True)
    print(result.stdout,end='')
    (Path(__file__).parent/'results/security-schema-result.json').write_text(result.stdout,encoding='utf-8')

if __name__=='__main__': main()
