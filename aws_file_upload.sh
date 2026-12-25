$regions = "CA","DE","FR","GB","IN","JP","KR","MX","RU","US"

foreach ($region in $regions) {
    aws s3 cp "${region}videos.csv" "s3://yt-datapipeline-bronze-ca-dev/youtube/raw-statistics/region=$($region.ToLower())/"
    aws s3 cp "${region}_category_id.json" "s3://yt-datapipeline-bronze-ca-dev/youtube/raw-statistics-reference/region=$($region.ToLower())/"
}