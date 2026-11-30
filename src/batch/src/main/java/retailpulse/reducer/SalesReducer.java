package retailpulse.reducer;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class SalesReducer
        extends Reducer<Text, LongWritable, Text, LongWritable> {

    @Override
    protected void reduce(
            Text key,
            Iterable<LongWritable> values,
            Context context
    ) throws IOException, InterruptedException {

        long total = 0;

        for (LongWritable value : values) {
            total += value.get();
        }

        context.write(key, new LongWritable(total));
    }
}