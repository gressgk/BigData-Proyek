package retailpulse;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import retailpulse.mapper.SalesMapper;
import retailpulse.reducer.SalesReducer;

public class Main {

    public static void main(String[] args) throws Exception {

        if (args.length != 2) {
            System.err.println("Usage: Main <input> <output>");
            System.exit(1);
        }

        Configuration config = new Configuration();

        Job job = Job.getInstance(
                config,
                "RetailPulse Historical Sales"
        );

        job.setJarByClass(Main.class);

        // Mapper and Reducer
        job.setMapperClass(SalesMapper.class);
        job.setCombinerClass(SalesReducer.class);
        job.setReducerClass(SalesReducer.class);

        // Output data types
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);

        // Number of reducers
        job.setNumReduceTasks(1);

        // Input and output paths
        FileInputFormat.addInputPath(
                job, new Path(args[0])
        );

        FileOutputFormat.setOutputPath(
                job, new Path(args[1])
        );

        // Execute MapReduce job
        boolean success = job.waitForCompletion(true);

        System.exit(success ? 0 : 1);
    }
}