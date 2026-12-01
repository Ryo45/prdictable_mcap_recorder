#include <rclcpp/rclcpp.hpp>

#include <array>
#include <cerrno>
#include <cstdint>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unistd.h>

namespace {

void append_le(uint8_t *bytes, uint64_t value, size_t length) {
  for (size_t i = 0; i < length; ++i) {
    bytes[i] = static_cast<uint8_t>(value >> (8 * i));
  }
}

void write_all(int pipe, const void *input, size_t length) {
  const auto *bytes = static_cast<const uint8_t *>(input);
  while (length) {
    const auto count = write(pipe, bytes, length);
    if (count < 0 && errno == EINTR) continue;
    if (count <= 0) {
      throw std::system_error(count ? errno : EIO, std::generic_category(), "bridge write");
    }
    bytes += count;
    length -= count;
  }
}

void packet(int pipe, const void *payload, size_t length, uint64_t stamp, size_t bound) {
  std::array<uint8_t, 12> header{};
  append_le(header.data(), length <= bound ? length : UINT32_MAX, 4);
  append_le(header.data() + 4, stamp, 8);
  write_all(pipe, header.data(), header.size());
  if (length <= bound) write_all(pipe, payload, length);
}

int run(int argc, char **argv) {
  if (argc != 6) throw std::runtime_error("expected topic, type, QoS, bound and schema");
  const std::string type = argv[2];
  const std::string policy = argv[3];
  const auto bound = std::stoul(argv[4]);
  const std::string schema = argv[5];
  if (type != "sensor_msgs/msg/Image" || (policy != "sensor-data" && policy != "reliable") ||
      bound < 4 || bound > (16 << 20) || schema.empty() || schema.size() > 32768) {
    throw std::runtime_error("invalid native image bridge configuration");
  }

  const int pipe = dup(STDOUT_FILENO);
  if (pipe < 0 || dup2(STDERR_FILENO, STDOUT_FILENO) < 0) {
    throw std::system_error(errno, std::generic_category(), "bridge stdout");
  }
  rclcpp::init(0, nullptr);
  auto node = std::make_shared<rclcpp::Node>("recorder_native_image_" + std::to_string(getpid()));
  auto qos = policy == "sensor-data" ? rclcpp::QoS(rclcpp::SensorDataQoS()) :
    rclcpp::QoS(10).reliable();
  auto subscription = node->create_generic_subscription(argv[1], type, qos,
      [pipe, bound](std::shared_ptr<rclcpp::SerializedMessage> message,
                    const rclcpp::MessageInfo &info) {
        const auto &serialized = message->get_rcl_serialized_message();
        const auto stamp = info.get_rmw_message_info().source_timestamp;
        packet(pipe, serialized.buffer, serialized.buffer_length, stamp > 0 ? stamp : 0, bound);
      });
  packet(pipe, schema.data(), schema.size(), 0, 32768);
  rclcpp::spin(node);
  close(pipe);
  if (rclcpp::ok()) rclcpp::shutdown();
  return 0;
}
}  // namespace

int main(int argc, char **argv) {
  try {
    return run(argc, argv);
  } catch (const std::exception &error) {
    std::cerr << error.what() << '\n';
    if (rclcpp::ok()) rclcpp::shutdown();
    return 1;
  }
}
