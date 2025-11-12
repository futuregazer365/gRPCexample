cmake_minimum_required(VERSION 3.16)

project(Callback_cross_platform C CXX)

# 设置Qt6路径
set(CMAKE_PREFIX_PATH "/home/ncdc/Qt/6.9.2/gcc_64")
set(CMAKE_PREFIX_PATH "/home/ncdc/Qt/5.15.2/gcc_64")
# 查找Qt组件，例如Core、Widgets、Network等
find_package(Qt5 COMPONENTS Core Widgets REQUIRED)
set(CMAKE_AUTOMOC ON)
set(CMAKE_AUTOUIC ON)
set(CMAKE_AUTORCC ON)

include(common.cmake)

# 将相对路径 ../../protos/controller.proto 转换为绝对路径，并存储到变量 controller_proto 中
get_filename_component(controller_proto "callbackserver/controller.proto" ABSOLUTE)
# 提取controller.proto所在目录
get_filename_component(controller_proto_path "${controller_proto}" PATH)

# 将相对路径转换为绝对路径，并存储到变量 QT_grpc_controller_proto 中
get_filename_component(QT_grpc_controller_proto "QT_grpc_callbackserver/QT_grpc_controller.proto" ABSOLUTE)
# 提取controller.proto所在目录
get_filename_component(QT_grpc_controller_proto_path "${QT_grpc_controller_proto}" PATH)

# 设置变量
set(controller_proto_srcs "${CMAKE_CURRENT_BINARY_DIR}/controller.pb.cc")
set(controller_proto_hdrs "${CMAKE_CURRENT_BINARY_DIR}/controller.pb.h")
set(controller_grpc_srcs "${CMAKE_CURRENT_BINARY_DIR}/controller.grpc.pb.cc")
set(controller_grpc_hdrs "${CMAKE_CURRENT_BINARY_DIR}/controller.grpc.pb.h")

set(QT_grpc_controller_proto_srcs "${CMAKE_CURRENT_BINARY_DIR}/QT_grpc_controller.pb.cc")
set(QT_grpc_controller_proto_hdrs "${CMAKE_CURRENT_BINARY_DIR}/QT_grpc_controller.pb.h")
set(QT_grpc_controller_grpc_srcs "${CMAKE_CURRENT_BINARY_DIR}/QT_grpc_controller.grpc.pb.cc")
set(QT_grpc_controller_grpc_hdrs "${CMAKE_CURRENT_BINARY_DIR}/QT_grpc_controller.grpc.pb.h")

# 生成基类文件
add_custom_command(
      OUTPUT "${controller_proto_srcs}" "${controller_proto_hdrs}" "${controller_grpc_srcs}" "${controller_grpc_hdrs}"
      COMMAND ${_PROTOBUF_PROTOC}
      ARGS --grpc_out "${CMAKE_CURRENT_BINARY_DIR}"
        --cpp_out "${CMAKE_CURRENT_BINARY_DIR}"
        -I "${controller_proto_path}"
        --plugin=protoc-gen-grpc="${_GRPC_CPP_PLUGIN_EXECUTABLE}"
        "${controller_proto}"
      DEPENDS "${controller_proto}")
# 生成基类文件
add_custom_command(
      OUTPUT "${QT_grpc_controller_proto_srcs}" "${QT_grpc_controller_proto_hdrs}" "${QT_grpc_controller_grpc_srcs}" "${QT_grpc_controller_grpc_hdrs}"
      COMMAND ${_PROTOBUF_PROTOC}
      ARGS --grpc_out "${CMAKE_CURRENT_BINARY_DIR}"
        --cpp_out "${CMAKE_CURRENT_BINARY_DIR}"
        -I "${QT_grpc_controller_proto_path}"
        --plugin=protoc-gen-grpc="${_GRPC_CPP_PLUGIN_EXECUTABLE}"
        "${QT_grpc_controller_proto}"
      DEPENDS "${QT_grpc_controller_proto}")
# 包含
include_directories("${CMAKE_CURRENT_BINARY_DIR}")

# controller_grpc_proto
add_library(controller_grpc_proto
  ${controller_proto_srcs}
  ${controller_proto_hdrs}
  ${controller_grpc_srcs}
  ${controller_grpc_hdrs})
target_link_libraries(controller_grpc_proto
  absl::check
  ${_REFLECTION}
  ${_GRPC_GRPCPP}
  ${_PROTOBUF_LIBPROTOBUF})

# QT_grpc_controller_grpc_proto
add_library(QT_grpc_controller_grpc_proto
  ${QT_grpc_controller_proto_srcs}
  ${QT_grpc_controller_proto_hdrs}
  ${QT_grpc_controller_grpc_srcs}
  ${QT_grpc_controller_grpc_hdrs})
target_link_libraries(QT_grpc_controller_grpc_proto
  absl::check
  ${_REFLECTION}
  ${_GRPC_GRPCPP}
  ${_PROTOBUF_LIBPROTOBUF})

# 可执行文件
add_executable(server "callbackserver/server.cc")
target_link_libraries(server
  controller_grpc_proto
  absl::check
  absl::flags
  absl::flags_parse
  absl::log
  absl::log_initialize
  ${_REFLECTION}
  ${_GRPC_GRPCPP}
  ${_PROTOBUF_LIBPROTOBUF})

# 可执行文件
add_executable(client "callbackclient/client.cc")
target_link_libraries(client
  controller_grpc_proto
  absl::check
  absl::flags
  absl::flags_parse
  absl::log
  absl::log_initialize
  ${_REFLECTION}
  ${_GRPC_GRPCPP}
  ${_PROTOBUF_LIBPROTOBUF})

# 可执行文件
add_executable(QT_grpc_callbackclient
  "QT_grpc_callbackclient/main.cpp"
  "QT_grpc_callbackclient/QT_grpc_callbackclient.cpp"
)
target_link_libraries(QT_grpc_callbackclient
  QT_grpc_controller_grpc_proto
  absl::check
  absl::flags
  absl::flags_parse
  absl::log
  absl::log_initialize
  Qt5::Core
  ${_REFLECTION}
  ${_GRPC_GRPCPP}
  ${_PROTOBUF_LIBPROTOBUF}) 
  
# 可执行文件
add_executable(QT_grpc_callbackserver
  "QT_grpc_callbackserver/QT_grpc_callbackserver.ui"
  "QT_grpc_callbackserver/main.cpp"
  "QT_grpc_callbackserver/QT_grpc_callbackserver.cpp"
  "QT_grpc_callbackserver/QT_grpc_callbackserver.qrc"
)
target_link_libraries(QT_grpc_callbackserver
  QT_grpc_controller_grpc_proto
  absl::check
  absl::flags
  absl::flags_parse
  absl::log
  absl::log_initialize
  Qt5::Core
  Qt5::Widgets
  ${_REFLECTION}
  ${_GRPC_GRPCPP}
  ${_PROTOBUF_LIBPROTOBUF})
