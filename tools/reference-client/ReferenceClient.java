import java.net.URI;
import java.security.PrivilegedExceptionAction;
import java.util.UUID;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.security.UserGroupInformation;

/** Independent official Hadoop client: no project SDK, generated stubs or mocks. */
public final class ReferenceClient {
  interface Check { String run() throws Exception; }
  static int failures;
  static void require(boolean value, String message) throws Exception {
    if (!value) throw new Exception(message);
  }
  static String quote(String value) {
    return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"")
      .replace("\r", "\\r").replace("\n", "\\n").replace("\t", "\\t") + "\"";
  }
  static void check(String name, Check action) {
    try {
      String detail=action.run();
      System.out.println("{\"case\":"+quote(name)+",\"passed\":true,\"detail\":"+quote(detail)+"}");
    } catch (Exception error) {
      failures++;
      System.out.println("{\"case\":"+quote(name)+",\"passed\":false,\"detail\":"+quote(error.getClass().getName()+": "+error.getMessage())+"}");
      error.printStackTrace(System.err);
    }
  }
  public static void main(String[] args) throws Exception {
    URI uri=URI.create(args[0]);
    short replication=Short.parseShort(args.length>1?args[1]:"1");
    require("hdfs".equals(uri.getScheme()) && "127.0.0.1".equals(uri.getHost()), "localhost HDFS only");
    Configuration conf=new Configuration(false);
    conf.set("fs.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem");
    conf.set("hadoop.security.authentication", "simple");
    conf.setInt("ipc.client.connect.max.retries",0);
    conf.setInt("ipc.client.connect.timeout",5000);
    conf.setInt("dfs.client.socket-timeout",5000);
    conf.setBoolean("dfs.client.retry.policy.enabled",false);
    conf.setInt("dfs.replication",replication);
    UserGroupInformation.setConfiguration(conf);
    UserGroupInformation.createRemoteUser("hdfs").doAs((PrivilegedExceptionAction<Void>)()-> {
      try (FileSystem fs=FileSystem.newInstance(uri,conf)) {
        Path base=new Path("/reference-"+UUID.randomUUID());
        Path source=new Path(base,"source");
        Path dest=new Path(base,"renamed");
        try {
          check("mkdirs",()-> {require(fs.mkdirs(source),"mkdirs returned false");return source.toString();});
          check("stat",()-> {FileStatus s=fs.getFileStatus(source);require(s.isDirectory(),"not a directory");require("hdfs".equals(s.getOwner()),"unexpected owner: "+s.getOwner());return "directory owner="+s.getOwner()+" permission="+s.getPermission();});
          check("listStatus",()-> {FileStatus[] entries=fs.listStatus(base);require(entries.length==1,"expected one entry, got "+entries.length);require("source".equals(entries[0].getPath().getName()),"wrong entry");return "one directory named source";});
          check("setPermission",()-> {fs.setPermission(source,new FsPermission((short)0700));require(fs.getFileStatus(source).getPermission().toShort()==0700,"permission did not persist");return "0700 persisted";});
          check("rename",()-> {require(fs.rename(source,dest),"rename returned false");require(!fs.exists(source)&&fs.isDirectory(dest),"rename postcondition failed");return "source absent; renamed directory present";});
          check("getContentSummary",()-> {ContentSummary s=fs.getContentSummary(base);require(s.getDirectoryCount()==2&&s.getFileCount()==0,"unexpected counts");return "directories=2 files=0";});
          check("missingStat",()-> {try {fs.getFileStatus(new Path(base,"does-not-exist"));throw new Exception("missing path returned status");}catch(java.io.FileNotFoundException expected){return "FileNotFoundException";}});
          check("createEmpty",()-> {try(FSDataOutputStream out=fs.create(new Path(dest,"empty"),new FsPermission((short)0600),false,4096,replication,4096,null)){}require(fs.getFileStatus(new Path(dest,"empty")).getLen()==0,"nonzero empty file");return "official create/complete produced length 0; replication="+replication;});
          check("deleteFile",()-> {require(fs.delete(new Path(dest,"empty")),"delete returned false");require(!fs.exists(new Path(dest,"empty")),"file remains");return "file absent";});
          byte[] payload=new byte[12037];
          for(int i=0;i<payload.length;i++) payload[i]=(byte)((i*37+11)&255);
          Path data=new Path(dest,"data");
          check("writeNonEmpty",()-> {try(FSDataOutputStream out=fs.create(data,new FsPermission((short)0600),false,4096,replication,4096,null)){out.write(payload);}require(fs.getFileStatus(data).getLen()==payload.length,"wrong file size");return "official write/close length="+payload.length+" blockSize=4096 replication="+replication;});
          check("readNonEmpty",()-> {byte[] actual=new byte[payload.length];try(FSDataInputStream in=fs.open(data)){in.readFully(actual);require(in.read()==-1,"extra data after expected end");}require(Arrays.equals(payload,actual),"byte comparison failed");return "official readFully verified all "+actual.length+" bytes and EOF";});
          check("blockLocations",()-> {BlockLocation[] blocks=fs.getFileBlockLocations(fs.getFileStatus(data),0,payload.length);require(blocks.length==3,"expected 3 blocks, got "+blocks.length);for(BlockLocation block:blocks)require(block.getHosts().length==replication,"replica location count mismatch");return "three located blocks with "+replication+" replicas each";});
          check("seekRead",()-> {byte[] actual=new byte[5000];try(FSDataInputStream in=fs.open(data)){in.seek(3000);in.readFully(actual);}require(Arrays.equals(Arrays.copyOfRange(payload,3000,8000),actual),"seek/range comparison failed");return "seek offset=3000 length=5000 verified across block boundaries";});
          check("deleteNonEmpty",()-> {require(fs.delete(data,false),"data delete returned false");require(!fs.exists(data),"data remains");return "nonempty multiblock file absent";});
          check("deleteDirectory",()-> {require(fs.delete(dest,false),"directory delete false");require(!fs.exists(dest),"directory remains");return "directory absent";});
        } finally {
          check("cleanupOwnNamespace",()-> {require(fs.delete(base,true),"cleanup returned false");require(!fs.exists(base),"namespace remains");return "own temporary namespace absent";});
        }
      }
      return null;
    });
    if(failures!=0) System.exit(1);
  }
}
