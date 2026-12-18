import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
public final class ReferenceFixture {
 public static void main(String[] args)throws Exception{
  Configuration conf=new Configuration(false);conf.set("fs.defaultFS",args[0]);conf.set("dfs.client.use.datanode.hostname","false");
  byte[] bytes=new byte[12037];for(int i=0;i<bytes.length;i++)bytes[i]=(byte)((i*31+7)%251);
  Files.write(Paths.get(args[1]),bytes);
  try(FileSystem fs=FileSystem.newInstance(new URI(args[0]),conf)){
   fs.mkdirs(new Path("/migration-fixture"));
   try(FSDataOutputStream out=fs.create(new Path("/migration-fixture/known-12037.bin"),true,4096,(short)3,4096)){out.write(bytes);out.hsync();}
   byte[] actual=new byte[bytes.length];try(FSDataInputStream in=fs.open(new Path("/migration-fixture/known-12037.bin"))){in.readFully(actual);if(in.read()!=-1)throw new AssertionError("trailingbytes");}
   if(!java.util.Arrays.equals(bytes,actual))throw new AssertionError("fixture mismatch");
  }
  System.out.println("fixture /migration-fixture/known-12037.bin12037bytes complete");
 }
}
