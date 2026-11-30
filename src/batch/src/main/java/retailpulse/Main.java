package retailpulse;

import org.apache.hadoop.conf.Configuration;

public class Main {

    public static void main(String[] args) {

        Configuration config = new Configuration();

        System.out.println("==============================");
        System.out.println("RetailPulse Batch Processing");
        System.out.println("==============================");

        System.out.println(
            "File System : " + config.get("fs.defaultFS")
        );

        System.out.println(
            "Framework   : " + config.get("mapreduce.framework.name")
        );

        System.out.println("Hadoop configuration loaded.");

    }

}