package seaweedfs.client;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

public class ReadChunks {

    public static List<SeaweedRead.VisibleInterval> readResolvedChunks(List<FilerProto.FileChunk> chunkList) throws IOException {
        List<Point> points = new ArrayList<>(chunkList.size() * 2);
        for (int i = 0; i < chunkList.size(); i++) {
            FilerProto.FileChunk chunk = chunkList.get(i);
            points.add(new Point(chunk.getOffset(), chunk, i, true));
            points.add(new Point(chunk.getOffset() + chunk.getSize(), chunk, i, false));
        }

        Collections.sort(points, new Comparator<Point>() {
            @Override
            public int compare(Point a, Point b) {
                int xComparison = Long.compare(a.x, b.x);
                if (xComparison != 0) {
                    return xComparison;
                }

                // If x values are equal, compare ts
                int tsComparison = Long.compare(a.ts, b.ts);
                if (tsComparison != 0) {
                    return tsComparison;
                }

                // The sort is stable, so an empty chunk keeps its start before its end
                return Integer.compare(a.order, b.order);
            }
        });

        long prevX = 0;
        List<SeaweedRead.VisibleInterval> visibles = new ArrayList<>();
        ArrayList<Point> queue = new ArrayList<>();
        for (Point point : points) {
            if (point.isStart) {
                if (queue.size() > 0) {
                    int lastIndex = queue.size() - 1;
                    Point lastPoint = queue.get(lastIndex);
                    if (point.x != prevX && point.isNewerThan(lastPoint)) {
                        addToVisibles(visibles, prevX, lastPoint, point);
                        prevX = point.x;
                    }
                }
                // insert into queue
                for (int i = queue.size(); i >= 0; i--) {
                    if (i == 0 || point.isNewerThan(queue.get(i - 1))) {
                        if (i == queue.size()) {
                            prevX = point.x;
                        }
                        queue.add(i, point);
                        break;
                    }
                }
            } else {
                int lastIndex = queue.size() - 1;
                int index = lastIndex;
                Point startPoint = null;
                for (; index >= 0; index--) {
                    startPoint = queue.get(index);
                    if (startPoint.order == point.order) {
                        queue.remove(index);
                        break;
                    }
                }
                if (index == lastIndex && startPoint != null) {
                    addToVisibles(visibles, prevX, startPoint, point);
                    prevX = point.x;
                }
            }
        }

        return visibles;

    }

    private static void addToVisibles(List<SeaweedRead.VisibleInterval> visibles, long prevX, Point startPoint, Point point) {
        if (prevX < point.x) {
            FilerProto.FileChunk chunk = startPoint.chunk;
            visibles.add(new SeaweedRead.VisibleInterval(
                    prevX,
                    point.x,
                    chunk.getFileId(),
                    chunk.getModifiedTsNs(),
                    prevX - chunk.getOffset(),
                    chunk.getOffset() == prevX && chunk.getSize() == prevX - startPoint.x,
                    chunk.getCipherKey().toByteArray(),
                    chunk.getIsCompressed()
            ));
        }
    }

    static class Point {
        long x;
        long ts;
        int order;
        FilerProto.FileChunk chunk;
        boolean isStart;

        public Point(long x, FilerProto.FileChunk chunk, int order, boolean isStart) {
            this.x = x;
            this.ts = chunk.getModifiedTsNs();
            this.order = order;
            this.chunk = chunk;
            this.isStart = isStart;
        }

        // Of two chunks with the same time the later one in the list counts, as in the filer.
        boolean isNewerThan(Point other) {
            return ts != other.ts ? ts > other.ts : order > other.order;
        }
    }

}
