package retailpulse;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import retailpulse.mapper.SalesMapper;
import retailpulse.mapper.OrderMapper;

import retailpulse.reducer.SalesReducer;
import retailpulse.reducer.OrderReducer;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;

import java.math.BigDecimal;
import java.math.RoundingMode;

public class Main {

    public static void main(String[] args) throws Exception {

        if (args.length != 2) {
            System.err.println("Usage: Main <input> <output>");
            System.exit(1);
        }

        Configuration config = new Configuration();

        Path input = new Path(args[0]);
        Path salesOutput = new Path(args[1]);

        Path orderOutput = new Path(
                salesOutput.getParent(), "orders"
        );

        // Job 1: Sales aggregation
        Job salesJob = createSalesJob(
                config, input, salesOutput
        );

        if (!salesJob.waitForCompletion(true)) {
            System.exit(1);
        }

        // Job 2: Distinct order aggregation
        Job orderJob = createOrderJob(
                config, input, orderOutput
        );

        if (!orderJob.waitForCompletion(true)) {
            System.exit(1);
        }

        // Get total unique orders
        long totalOrders = orderJob.getCounters()
                .findCounter("ORDER_METRICS", "TOTAL_ORDERS")
                .getValue();

        // Get total revenue from Job 1
        long revenueCents = getTotalRevenue(
                config, salesOutput
        );

        BigDecimal revenue = BigDecimal.valueOf(
                revenueCents, 2
        );

        // Calculate Average Order Value
        BigDecimal aov = BigDecimal.ZERO.setScale(2);

        if (totalOrders > 0) {

            aov = revenue.divide(
                    BigDecimal.valueOf(totalOrders),
                    2,
                    RoundingMode.HALF_UP
            );
        }

        // Save summary to HDFS
        FileSystem fs = salesOutput.getFileSystem(config);

        Path summaryFile = new Path(
                orderOutput, "_summary.tsv"
        );

        try (BufferedWriter writer = new BufferedWriter(
                new OutputStreamWriter(
                        fs.create(summaryFile, true),
                        StandardCharsets.UTF_8
                ))) {

            writer.write("total_orders\t" + totalOrders);
            writer.newLine();

            writer.write("average_order_value\t"
                    + aov.toPlainString());
            writer.newLine();
        }

        System.out.println("==============================");
        System.out.println("RetailPulse Order Metrics");
        System.out.println("==============================");

        System.out.println("Total Revenue : "
                + revenue.toPlainString() + " BRL");

        System.out.println("Total Orders  : " + totalOrders);

        System.out.println("AOV           : "
                + aov.toPlainString() + " BRL");

        System.exit(0);
    }

    // Configure Sales MapReduce Job
    private static Job createSalesJob(
            Configuration config,
            Path input,
            Path output
    ) throws Exception {

        Job job = Job.getInstance(
                config, "RetailPulse Historical Sales"
        );

        job.setJarByClass(Main.class);

        job.setMapperClass(SalesMapper.class);
        job.setCombinerClass(SalesReducer.class);
        job.setReducerClass(SalesReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);

        job.setNumReduceTasks(1);

        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);

        return job;
    }

    // Configure Distinct Order MapReduce Job
    private static Job createOrderJob(
            Configuration config,
            Path input,
            Path output
    ) throws Exception {

        Job job = Job.getInstance(
                config, "RetailPulse Distinct Orders"
        );

        job.setJarByClass(Main.class);

        job.setMapperClass(OrderMapper.class);
        job.setReducerClass(OrderReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(NullWritable.class);

        job.setNumReduceTasks(1);

        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);

        return job;
    }

    // Read total revenue from Sales Job output
    private static long getTotalRevenue(
            Configuration config,
            Path output
    ) throws Exception {

        FileSystem fs = output.getFileSystem(config);

        Path resultFile = new Path(
                output, "part-r-00000"
        );

        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(
                        fs.open(resultFile),
                        StandardCharsets.UTF_8
                ))) {

            String line;

            while ((line = reader.readLine()) != null) {

                String[] parts = line.split("\t", 2);

                if (parts.length == 2
                        && parts[0].equals("total_revenue")) {

                    return Long.parseLong(parts[1]);
                }
            }
        }

        throw new IllegalStateException(
                "Total revenue not found in sales output."
        );
    }
}