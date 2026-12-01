#include <rclcpp/rclcpp.hpp>
#include <rclcpp/serialization.hpp>
#include <rmw/rmw.h>
#include <sensor_msgs/msg/image.hpp>
#include <zlib.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <fcntl.h>
#include <iostream>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <vector>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

namespace {
using Image = sensor_msgs::msg::Image;
using Clock = std::chrono::steady_clock;
using Ns = std::chrono::nanoseconds;
using namespace std::chrono_literals;
constexpr uint64_t second = 1'000'000'000;

uint64_t nanos(Clock::duration d) {
  return static_cast<uint64_t>(std::chrono::duration_cast<Ns>(d).count());
}
uint64_t timestamp() { return nanos(Clock::now().time_since_epoch()); }

void save_new(const std::string &path, const std::string &contents) {
  const int fd = open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
  if (fd < 0) throw std::system_error(errno, std::generic_category(), path);
  size_t offset = 0;
  while (offset < contents.size()) {
    const auto written = write(fd, contents.data() + offset, contents.size() - offset);
    if (written < 0 && errno == EINTR) continue;
    if (written <= 0) {
      const auto error = written == 0 ? EIO : errno;
      close(fd);
      throw std::system_error(error, std::generic_category(), path);
    }
    offset += static_cast<size_t>(written);
  }
  if (close(fd) < 0) throw std::system_error(errno, std::generic_category(), path);
}

uint64_t cpu_time(clockid_t id) {
  timespec ts{};
  if (clock_gettime(id, &ts) != 0) throw std::runtime_error("clock_gettime failed");
  return static_cast<uint64_t>(ts.tv_sec) * second + ts.tv_nsec;
}

struct Histogram {
  std::array<uint64_t, 64 * 16> buckets{};
  uint64_t count{}, maximum{};
  void add(uint64_t value) {
    const auto exponent = std::bit_width(value | 1) - 1;
    const auto shift = exponent >= 4 ? exponent - 4 : 0;
    ++buckets[16 * exponent + ((value >> shift) & 15)];
    ++count;
    maximum = std::max(maximum, value);
  }
  uint64_t percentile(unsigned p) const {
    const uint64_t target = (count * p + 99) / 100;
    uint64_t seen = 0;
    for (size_t i = 0; i < buckets.size(); ++i) {
      seen += buckets[i];
      if (seen >= target) {
        const auto exponent = i / 16;
        if (exponent < 4) return i % 16;
        const auto shift = exponent - 4;
        const uint64_t upper = (uint64_t{1} << exponent) |
          (((static_cast<uint64_t>(i % 16) + 1) << shift) - 1);
        return std::min(maximum, upper);
      }
    }
    return maximum;
  }
  void write(std::ostream &out) const {
    out << "{\"count\":" << count << ",\"p50\":" << percentile(50) << ",\"p95\":"
        << percentile(95) << ",\"p99\":" << percentile(99) << ",\"max\":" << maximum << '}';
  }
};

struct Config {
  uint64_t width{1920}, height{1080}, cameras{1}, images{16}, fps{30}, seconds{1}, seed{42};
  uint64_t max_memory{128ULL << 20}, max_wire_bytes{256ULL << 20};
  std::string format{"rgb8"}, pattern{"random"}, qos{"reliable"}, prefix{"/recorder_bench"};
  std::string report, start_file;
  bool receive{}, no_subscriber{}, catch_up{};
  uint64_t bytes() const { return width * height * (format == "rgb8" ? 3 : 1); }
  std::string topic(size_t camera) const {
    return prefix + "/camera_" + std::to_string(camera) + "/image_raw";
  }
};

uint64_t number(const std::string &value) {
  size_t end = 0;
  if (value.empty() || value.find_first_not_of("0123456789") != std::string::npos)
    throw std::runtime_error("expected a non-negative integer");
  const auto parsed = std::stoull(value, &end);
  if (end != value.size()) throw std::runtime_error("invalid integer");
  return parsed;
}

Config arguments(int argc, char **argv) {
  Config cfg;
  for (int i = 1; i < argc; ++i) {
    const std::string option = argv[i];
    if (option == "--receive") { cfg.receive = true; continue; }
    if (option == "--allow-no-subscriber") { cfg.no_subscriber = true; continue; }
    if (option == "--catch-up") { cfg.catch_up = true; continue; }
    if (++i == argc) throw std::runtime_error("missing option value: " + option);
    const std::string value = argv[i];
    if (option == "--width") cfg.width = number(value);
    else if (option == "--height") cfg.height = number(value);
    else if (option == "--cameras") cfg.cameras = number(value);
    else if (option == "--images") cfg.images = number(value);
    else if (option == "--fps") cfg.fps = number(value);
    else if (option == "--seconds") cfg.seconds = number(value);
    else if (option == "--seed") cfg.seed = number(value);
    else if (option == "--max-memory") cfg.max_memory = number(value);
    else if (option == "--max-wire-bytes") cfg.max_wire_bytes = number(value);
    else if (option == "--format") cfg.format = value;
    else if (option == "--pattern") cfg.pattern = value;
    else if (option == "--qos") cfg.qos = value;
    else if (option == "--prefix") cfg.prefix = value;
    else if (option == "--report") cfg.report = value;
    else if (option == "--start-file") cfg.start_file = value;
    else throw std::runtime_error("unknown option: " + option);
  }
  if (!cfg.width || !cfg.height || cfg.width > (1 << 24) || cfg.height > (1 << 24) ||
      !cfg.cameras || cfg.cameras > 8 || !cfg.images || cfg.images > 64 ||
      cfg.fps > 10000 || !cfg.seconds || cfg.seconds > 120 ||
      (cfg.format != "rgb8" && cfg.format != "mono8") ||
      (cfg.pattern != "random" && cfg.pattern != "constant") ||
      (cfg.qos != "reliable" && cfg.qos != "sensor-data") ||
      cfg.prefix.empty() || cfg.prefix[0] != '/' ||
      cfg.prefix.find_first_not_of("/abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789") !=
        std::string::npos ||
      cfg.bytes() > (16 << 20) - 256 ||
      (!cfg.receive && ((cfg.bytes() + 256) * (cfg.images * cfg.cameras + 1) > cfg.max_memory ||
        (cfg.bytes() + 256) * cfg.cameras > cfg.max_wire_bytes)) ||
      cfg.report.empty()) {
    throw std::runtime_error("invalid image dimensions, workload, output cap, or memory budget");
  }
  return cfg;
}

struct Dataset {
  std::vector<rclcpp::SerializedMessage> images;
  std::vector<uint32_t> tail_crc;
  uint64_t size{};
  uint32_t encapsulation{};
};

struct Stats {
  uint64_t ok{}, failed{}, payload{}, serialized{}, missed{}, cpu{}, first{}, last{};
  uint64_t first_due{}, last_due{};
  Histogram service, lateness;
};

uint64_t random_word(uint64_t &state) {
  uint64_t word = (state += 0x9e3779b97f4a7c15ULL);
  word = (word ^ (word >> 30)) * 0xbf58476d1ce4e5b9ULL;
  word = (word ^ (word >> 27)) * 0x94d049bb133111ebULL;
  return word ^ (word >> 31);
}

Dataset prepare(const Config &cfg, uint64_t camera) {
  Image image;
  image.header.frame_id = "bench_camera";
  image.width = static_cast<uint32_t>(cfg.width);
  image.height = static_cast<uint32_t>(cfg.height);
  image.encoding = cfg.format;
  image.step = static_cast<uint32_t>(cfg.bytes() / cfg.height);
  image.data.resize(cfg.bytes());
  rclcpp::Serialization<Image> serialize;
  Dataset data;
  data.images.reserve(cfg.images);
  data.tail_crc.reserve(cfg.images);
  for (uint64_t index = 0; index < cfg.images; ++index) {
    uint64_t state = cfg.seed ^ (camera << 32) ^ index;
    if (cfg.pattern == "constant") {
      std::fill(image.data.begin(), image.data.end(), static_cast<uint8_t>(state));
    } else {
      for (size_t at = 0; at < image.data.size(); at += sizeof(uint64_t)) {
        const auto word = random_word(state);
        for (size_t byte = 0; byte < std::min(size_t{8}, image.data.size() - at); ++byte)
          image.data[at + byte] = static_cast<uint8_t>(word >> (byte * 8));
      }
    }
    auto &item = data.images.emplace_back(cfg.bytes() + 256);
    serialize.serialize_message(&image, &item);
    auto &raw = item.get_rcl_serialized_message();
    const auto padded = (raw.buffer_length + 3) & ~size_t{3};
    if (padded > raw.buffer_capacity || raw.buffer_length < 12 ||
        raw.buffer[0] != 0 || raw.buffer[1] != 1)
      throw std::runtime_error("expected little-endian CDR v1");
    std::fill(raw.buffer + raw.buffer_length, raw.buffer + padded, 0);
    raw.buffer_length = padded;
    data.size = padded;
    data.encapsulation = raw.buffer[0] | (raw.buffer[1] << 8) |
      (static_cast<uint32_t>(raw.buffer[2]) << 16) | (static_cast<uint32_t>(raw.buffer[3]) << 24);
    data.tail_crc.push_back(static_cast<uint32_t>(crc32(0, raw.buffer + 12, padded - 12)));
  }
  return data;
}

void put_u32(uint8_t *dest, uint32_t value) {
  for (size_t i = 0; i < 4; ++i) dest[i] = static_cast<uint8_t>(value >> (i * 8));
}

void publish(const Config &cfg, size_t camera, Clock::time_point begin,
             const rclcpp::Publisher<Image>::SharedPtr &publisher, Dataset &data, Stats &stats) {
  const auto cpu = cpu_time(CLOCK_THREAD_CPUTIME_ID);
  const auto phase = cfg.fps ? camera * second / (cfg.cameras * cfg.fps) : 0;
  const auto start = begin + Ns(phase);
  const auto end = begin + std::chrono::seconds(cfg.seconds);
  const auto max_messages = cfg.max_wire_bytes / cfg.cameras / data.size;
  uint64_t tick = 0;
  std::this_thread::sleep_until(start);
  while (rclcpp::ok() && stats.ok < max_messages) {
    auto now = Clock::now();
    if (now >= end) break;
    auto due = cfg.fps ? start + Ns(tick * second / cfg.fps) : now;
    if (due >= end) {
      std::this_thread::sleep_until(end);
      break;
    }
    std::this_thread::sleep_until(due);
    now = Clock::now();
    if (now >= end || !rclcpp::ok()) break;
    if (cfg.fps && !cfg.catch_up) {
      const auto latest = ((nanos(now - start) + 1) * cfg.fps - 1) / second;
      if (latest > tick) {
        stats.missed += latest - tick;
        tick = latest;
        due = start + Ns(tick * second / cfg.fps);
      }
    }
    ++tick;
    if (!stats.ok) {
      stats.first = nanos(now.time_since_epoch());
      stats.first_due = nanos(due.time_since_epoch());
    }
    stats.last_due = nanos(due.time_since_epoch());
    if (cfg.fps) stats.lateness.add(nanos(now - due));
    auto &message = data.images[stats.ok % data.images.size()];
    auto *bytes = message.get_rcl_serialized_message().buffer;
    // The fixed Image.header.stamp carries the benchmark sequence. Pixel bytes are immutable.
    put_u32(bytes + 4, static_cast<uint32_t>(stats.ok / second));
    put_u32(bytes + 8, static_cast<uint32_t>(stats.ok % second));
    try {
      publisher->publish(message);
    } catch (const std::exception &error) {
      ++stats.failed;
      std::cerr << "publish failed on " << cfg.topic(camera) << ' ' << error.what() << '\n';
      break;
    }
    const auto finished = Clock::now();
    stats.service.add(nanos(finished - now));
    stats.last = nanos(finished.time_since_epoch());
    ++stats.ok;
    stats.payload += cfg.bytes();
    stats.serialized += data.size;
  }
  stats.cpu = cpu_time(CLOCK_THREAD_CPUTIME_ID) - cpu;
}

void print_report(const Config &cfg, const std::vector<Stats> &stats, const std::vector<Dataset> &data,
                  uint64_t begin, uint64_t end, uint64_t cpu, uint64_t prep,
                  uint64_t ack_wait = 0, std::optional<bool> acknowledged = std::nullopt) {
  rusage usage{};
  getrusage(RUSAGE_SELF, &usage);
  std::ostringstream out;
  out << "{\"rmw\":\"" << rmw_get_implementation_identifier() << "\",\"qos\":\"" << cfg.qos
      << "\",\"begin_ns\":" << begin << ",\"end_ns\":" << end << ",\"preparation_ns\":" << prep
      << ",\"cpu_ns\":" << cpu << ",\"peak_rss_bytes\":" << static_cast<uint64_t>(usage.ru_maxrss) * 1024
      << ",\"ack_wait_ns\":" << ack_wait << ",\"reliable_ack_confirmed\":"
      << (acknowledged ? (*acknowledged ? "true" : "false") : "null")
      << ",\"target_payload_Bps\":" << cfg.fps * cfg.bytes() * cfg.cameras
      << ",\"topics\":[";
  for (size_t i = 0; i < stats.size(); ++i) {
    const auto &s = stats[i];
    if (i) out << ',';
    out << "{\"topic\":\"" << cfg.topic(i) << "\",\"ok\":" << s.ok << ",\"failed\":" << s.failed
        << ",\"payload_bytes\":" << s.payload << ",\"serialized_bytes\":" << s.serialized
        << ",\"payload_Bps\":" << (end > begin ? static_cast<double>(s.payload) * second / (end-begin) : 0)
        << ",\"missed_schedule\":" << s.missed << ",\"thread_cpu_ns\":" << s.cpu
        << ",\"first_ns\":" << s.first << ",\"last_ns\":" << s.last
        << ",\"first_due_ns\":" << s.first_due << ",\"last_due_ns\":" << s.last_due
        << ",\"submit_ns\":";
    s.service.write(out);
    out << ",\"schedule_delay_ns\":";
    s.lateness.write(out);
    if (!data.empty()) {
      const auto &d = data[i];
      out << ",\"set_bytes\":" << d.size * d.images.size() << ",\"cdr_size\":" << d.size
          << ",\"encapsulation_le\":" << d.encapsulation << ",\"tail_crc32\":[";
      for (size_t j = 0; j < d.tail_crc.size(); ++j) {
        if (j) out << ',';
        out << d.tail_crc[j];
      }
      out << ']';
    }
    out << '}';
  }
  out << "]}\n";
  save_new(cfg.report, out.str());
}

int run(const Config &cfg) {
  rclcpp::init(0, nullptr);
  const auto node = std::make_shared<rclcpp::Node>(cfg.receive ? "image_bench_receiver" : "image_bench_sender");
  auto qos = cfg.qos == "sensor-data" ? rclcpp::QoS(rclcpp::SensorDataQoS()) : rclcpp::QoS(10).reliable();
  std::vector<Stats> stats(cfg.cameras);
  std::vector<Dataset> data;
  if (cfg.receive) {
    std::vector<rclcpp::GenericSubscription::SharedPtr> subs;
    for (size_t i = 0; i < stats.size(); ++i) {
      subs.push_back(node->create_generic_subscription(cfg.topic(i), "sensor_msgs/msg/Image", qos,
        [&, i](std::shared_ptr<rclcpp::SerializedMessage> msg) {
          auto &s = stats[i];
          const auto now = timestamp();
          if (!s.ok) s.first = now;
          s.last = now;
          ++s.ok;
          s.payload += cfg.bytes();
          s.serialized += msg->size();
        }));
    }
    rclcpp::executors::SingleThreadedExecutor executor;
    executor.add_node(node);
    const auto begin = Clock::now();
    const auto cpu = cpu_time(CLOCK_PROCESS_CPUTIME_ID);
    while (rclcpp::ok() && nanos(Clock::now() - begin) < cfg.seconds * second) {
      executor.spin_once(10ms);
    }
    print_report(cfg, stats, data, nanos(begin.time_since_epoch()), timestamp(),
                 cpu_time(CLOCK_PROCESS_CPUTIME_ID) - cpu, 0);
    if (rclcpp::ok()) rclcpp::shutdown();
    return 0;
  }

  const auto preparing = Clock::now();
  std::vector<rclcpp::Publisher<Image>::SharedPtr> pubs;
  for (size_t camera = 0; camera < cfg.cameras; ++camera) {
    data.push_back(prepare(cfg, camera));
    pubs.push_back(node->create_publisher<Image>(cfg.topic(camera), qos));
  }
  const auto prep = nanos(Clock::now() - preparing);
  if (!cfg.no_subscriber) {
    const auto limit = Clock::now() + 15s;
    while (std::ranges::any_of(pubs, [](const auto &pub) { return !pub->get_subscription_count(); })) {
      if (!rclcpp::ok() || Clock::now() > limit) throw std::runtime_error("subscriber discovery timed out");
      std::this_thread::sleep_for(10ms);
    }
  }
  const auto cpu = cpu_time(CLOCK_PROCESS_CPUTIME_ID);
  const auto begin = Clock::now() + (cfg.start_file.empty() ? 5ms : 100ms);
  if (!cfg.start_file.empty()) {
    save_new(cfg.start_file, std::to_string(nanos(begin.time_since_epoch())) + '\n');
  }
  {
    std::vector<std::jthread> threads;
    for (size_t i = 0; i < stats.size(); ++i) {
      threads.emplace_back([&, i] { publish(cfg, i, begin, pubs[i], data[i], stats[i]); });
    }
  }
  const auto end = timestamp();
  const auto measured_cpu = cpu_time(CLOCK_PROCESS_CPUTIME_ID) - cpu;
  std::optional<bool> acknowledged;
  if (!cfg.no_subscriber && cfg.qos == "reliable") {
    acknowledged = true;
    for (const auto &pub : pubs) {
      if (!pub->wait_for_all_acked(2s)) acknowledged = false;
    }
  }
  print_report(cfg, stats, data, nanos(begin.time_since_epoch()), end, measured_cpu, prep,
               acknowledged ? timestamp() - end : 0, acknowledged);
  if (rclcpp::ok()) rclcpp::shutdown();
  return std::ranges::any_of(stats, [](const Stats &s) { return s.failed || !s.ok; }) ? 1 : 0;
}
}  // namespace

int main(int argc, char **argv) {
  try {
    return run(arguments(argc, argv));
  } catch (const std::exception &error) {
    std::cerr << error.what() << '\n';
    if (rclcpp::ok()) rclcpp::shutdown();
    return 1;
  }
}
